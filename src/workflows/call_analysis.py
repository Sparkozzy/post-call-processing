from datetime import datetime, timedelta, timezone
from typing import Dict, Any, List
import json
import os
import httpx
from supabase import Client
from langchain_openai import OpenAIEmbeddings, ChatOpenAI
from langchain_community.vectorstores import SupabaseVectorStore
from langchain_core.prompts import PromptTemplate
from src.edw.tracker import EDWTracker
from src.edw.openai_cost_tracker import extract_usage_from_langchain_response, record_ledger_usage_async
from src.database.supabase_client import get_supabase_master
from src.workflows.retentativa import run_retentativa_workflow


async def run_call_analysis_workflow(
    tenant_db: Client,
    client_config: Dict[str, Any],
    payload: Dict[str, Any],
    parent_execution_id: str
) -> Dict[str, Any]:
    """
    Workflow 2: post_call_analysis_ai
    Agente autônomo de IA que analisa a transcrição, consulta RAG no Supabase Master,
    conta tentativas únicas por call_id e decide se e quando ligar novamente.
    """
    cid = client_config.get("client_id") if client_config else None
    tracker = EDWTracker(tenant_db, "post_call_analysis_ai", trigger_event_id=parent_execution_id, client_id=cid)
    tracker.start_execution(payload)

    try:
        call_obj = payload.get("call", {})
        call_id = call_obj.get("call_id")
        to_number = call_obj.get("to_number")
        transcript = call_obj.get("transcript") or ""
        dynamic_vars = call_obj.get("retell_llm_dynamic_variables", {})
        customer_name = dynamic_vars.get("nome") or dynamic_vars.get("customer_name") or ""
        customer_email = dynamic_vars.get("email") or ""

        # Step 1: History Check (Distinct call_ids & Hourly Rate Limit)
        step1_id = tracker.start_step("history_check", input_data={"to_number": to_number})
        
        history_res = tenant_db.table("Retell_calls_Mindflow") \
            .select("call_id, created_at") \
            .eq("to_number", to_number) \
            .execute()
        
        seen_call_ids = set()
        one_hour_ago = datetime.now(timezone.utc) - timedelta(hours=1)
        calls_last_hour = 0

        if history_res.data:
            for row in history_res.data:
                c_id = row.get("call_id")
                if c_id:
                    seen_call_ids.add(c_id)
                
                created_at_str = row.get("created_at")
                if created_at_str:
                    try:
                        c_time = datetime.fromisoformat(created_at_str.replace("Z", "+00:00"))
                        if c_time >= one_hour_ago:
                            calls_last_hour += 1
                    except Exception:
                        pass

        total_unique_attempts = len(seen_call_ids)
        tracker.finish_step_success(step1_id, {
            "total_unique_attempts": total_unique_attempts,
            "calls_last_hour": calls_last_hour
        })

        # Step 2: Vector RAG in Supabase Master (Ryan Project)
        step2_id = tracker.start_step("vector_rag_master", input_data={"transcript_length": len(transcript)})
        master_db = get_supabase_master()
        
        rag_examples = []
        try:
            embeddings = OpenAIEmbeddings()
            vector_store = SupabaseVectorStore(
                client=master_db,
                table_name="documents_fil",
                query_name="match_documents_fil",
                embedding=embeddings
            )
            docs = vector_store.similarity_search(transcript, k=2)
            for doc in docs:
                rag_examples.append({
                    "page_content": doc.page_content,
                    "metadata": doc.metadata
                })
        except Exception as rag_err:
            # Fallback seguro caso embeddings/RPC falhe
            rag_examples = [{"note": f"Erro na consulta RAG Master: {str(rag_err)}"}]

        tracker.finish_step_success(step2_id, {"rag_examples_found": len(rag_examples)})

        # Step 3: AI Agent Decision Evaluation
        step3_id = tracker.start_step("agent_evaluation", input_data={"transcript": transcript[:100]})
        
        system_prompt_text = """
==<role>Estrategista de Conversão MindFlow. Analise a intencionalidade comercial desta ligação com precisão.</role>
Analise a transcrição abaixo e os exemplos históricos RAG para decidir se deve ligar novamente ("Ligar?") e em quantos minutos ("min").

REGRAS CRÍTICAS DE DECISÃO:
1. OPT-OUT / DESINTERESSE / CANCELAMENTO:
   Se o lead pedir expressamente para cancelar, tirar da lista, não ligar mais, parar de ligar, demonstrar irritação com ligações repetidas, ou se for engano/número errado:
   -> Você DEVE definir OBRIGATORIAMENTE "Ligar?": false e "min": 0.
   -> Jamais agende nova ligação ou tente reengajar quem pediu para sair da lista.

2. INTERVALO DE RETENTATIVA ("min"):
   Se o lead demonstrar interesse ou pedir para retornar em outro momento/dia, defina "Ligar?": true e "min" como o tempo adequado em minutos (ex: 60 para 1 hora, 120 para 2 horas, 1440 para o dia seguinte). Nunca defina min=0 quando Ligar?=true.

Retorne APENAS um JSON válido sem markdown no formato:
{{
  "pense": "explicação curta da decisão",
  "Ligar?": true ou false,
  "min": número em minutos (0 se Ligar? = false),
  "alerta_sdr": "mensagem direta SDR",
  "context": "resumo para CRM",
  "causa_raiz": "Humano | Caixa Postal | URA | Queda | Falha",
  "nivel_interesse": "Quente | Morno | Frio | Nulo",
  "drop_state": "Abertura | Discovery | Pitch | Close | Nulo"
}}

Exemplos RAG:
{rag_examples}

Transcrição da ligação:
{transcript}
"""
        prompt = PromptTemplate(
            template=system_prompt_text,
            input_variables=["rag_examples", "transcript"]
        )
        
        model_name = client_config.get("fallback_llm_model") or "gpt-4o-mini"
        llm = ChatOpenAI(model=model_name, temperature=0.2)
        chain = prompt | llm
        
        llm_response = await chain.ainvoke({
            "rag_examples": json.dumps(rag_examples, ensure_ascii=False),
            "transcript": transcript
        })
        
        content = llm_response.content.strip()
        if content.startswith("```"):
            content = content.split("\n", 1)[-1].rsplit("\n", 1)[0].replace("json", "").strip()

        try:
            agent_decision = json.loads(content)
        except Exception:
            agent_decision = {
                "pense": "Fallback por falha de parser",
                "Ligar?": True,
                "min": 120,
                "alerta_sdr": "⚪ *NULO* | Analisar manualmente",
                "context": "Transcrição processada com fallback",
                "causa_raiz": "Falha",
                "nivel_interesse": "Nulo",
                "drop_state": "Nulo"
            }

        llm_usage = extract_usage_from_langchain_response(llm_response, fallback_model=model_name)
        tracker.finish_step_success(step3_id, agent_decision, llm_usage=llm_usage)
        await record_ledger_usage_async(
            master_supabase=master_db,
            client_id=cid,
            service_name="post-call-processing",
            operation="post_call_analysis_ai",
            usage=llm_usage,
            channel="ligacao",
            execution_id=tracker.execution_id,
            step_id=step3_id,
            requested_model=model_name,
        )

        # Step 4: Update Database Record (Metrics & Summary)
        step4_id = tracker.start_step("update_call_record", input_data={"call_id": call_id})
        update_data = {
            "transcript": transcript,
            "call_summary": agent_decision.get("context"),
            "LLM_token_usage": str(call_obj.get("llm_token_usage", "")),
        }
        if call_obj.get("duration_ms") is not None:
            try:
                update_data["Duracao"] = str(round(float(call_obj.get("duration_ms")) / 1000.0, 3))
            except (ValueError, TypeError):
                pass
        if call_obj.get("combined_cost"):
            update_data["combined_cost"] = str(call_obj.get("combined_cost"))

        tenant_db.table("Retell_calls_Mindflow") \
            .update(update_data) \
            .eq("call_id", call_id) \
            .execute()
        tracker.finish_step_success(step4_id, {"status": "updated"})

        # Step 5: Direct Dispatch to pre_call_processing API
        step5_id = tracker.start_step("decision_routing", input_data={"Ligar?": agent_decision.get("Ligar?"), "min": agent_decision.get("min")})
        
        should_call = bool(agent_decision.get("Ligar?"))
        delay_minutes = int(agent_decision.get("min") or 0)
        
        routing_result = None

        if should_call:
            routing_result = "dispatched_to_pre_call_api"
            pre_call_url = client_config.get("pre_call_processing_url") or "https://call-github.bkpxmb.easypanel.host/webhook"
            
            prompt_id_val = str(client_config.get("prompt_id") or "1")
            
            # Trava 1: Blindagem Estrita de Horário Comercial (BRT)
            br_tz = timezone(timedelta(hours=-3))
            now_brt = datetime.now(br_tz)
            start_str = str(client_config.get("business_hours_start") or "08:00")
            end_str = str(client_config.get("business_hours_end") or "20:00")
            start_hour = int(start_str.split(":")[0])
            end_hour = int(end_str.split(":")[0])

            quando_ligar_iso = None
            if delay_minutes > 0:
                data_futura = now_brt + timedelta(minutes=delay_minutes)
            else:
                data_futura = now_brt

            if data_futura.hour < start_hour or data_futura.hour >= end_hour or data_futura.weekday() >= 5:
                data_futura = data_futura.replace(hour=start_hour, minute=0, second=0, microsecond=0)
                if data_futura <= now_brt:
                    data_futura += timedelta(days=1)
                while data_futura.weekday() >= 5:
                    data_futura += timedelta(days=1)
                quando_ligar_iso = data_futura.isoformat()
            elif delay_minutes > 0:
                quando_ligar_iso = data_futura.isoformat()

            resolved_agent_id = (
                client_config.get("agent_id")
                or client_config.get("agent_id_ligacao_whatsapp")
                or call_obj.get("agent_id")
                or ""
            )
            pre_call_payload = {
                "workflow_name": "pre_call_processing",
                "execution_id": f"ai_decision_{call_id}",
                "client_id": client_config.get("client_id"),
                "numero": to_number,
                "nome": customer_name,
                "email": customer_email,
                "agent_id": resolved_agent_id,
                "Prompt_id": prompt_id_val,
                "quando_ligar": quando_ligar_iso,
                "contexto": agent_decision.get("context") or "Nova chamada solicitada por decisão do agente de IA."
            }

            try:
                async with httpx.AsyncClient() as http_client:
                    resp = await http_client.post(
                        pre_call_url,
                        json=pre_call_payload,
                        headers={
                            "Content-Type": "application/json",
                            "X-API-Key": os.getenv("WEBHOOK_API_KEY") or "mf_sk_2026_pre_call_xK9v3Qm7bR4wT1nZ"
                        },
                        timeout=15.0
                    )
                    if resp.status_code == 403:
                        routing_result = "aborted_quota_exceeded"
                        dispatch_status = {"status": "aborted_quota_exceeded", "status_code": 403}
                    elif resp.status_code in (200, 201, 202):
                        dispatch_status = resp.json()
                    else:
                        dispatch_status = {"error": resp.text, "status_code": resp.status_code}
            except Exception as dispatch_err:
                dispatch_status = {"error": str(dispatch_err)}

        else:
            routing_result = "finished_no_retrial"
            dispatch_status = None

        tracker.finish_step_success(step5_id, {"routing_result": routing_result, "dispatch_status": dispatch_status})
        output_res = {"status": "completed", "agent_decision": agent_decision, "routing_result": routing_result, "dispatch_status": dispatch_status}
        tracker.finish_execution_success(output_res)
        return output_res

    except Exception as e:
        error_msg = str(e)
        tracker.finish_execution_failed(error_msg)
        raise e

