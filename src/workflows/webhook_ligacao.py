import asyncio
import os
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from typing import Dict, Any
from supabase import Client
import httpx
from src.config import settings
from src.database.supabase_client import get_supabase_master
from src.edw.tracker import EDWTracker
from src.workflows.call_analysis import run_call_analysis_workflow
from src.workflows.retentativa import run_retentativa_workflow

_call_predict_locks: Dict[str, asyncio.Lock] = {}
_local_trunk_fails: Dict[str, tuple[int, float]] = {}
_local_circuit_open: Dict[str, float] = {}


async def _record_call_quota_and_cancel_csv(
    cid: Any,
    call_id: Any,
    duration_ms: Any,
    tracker: EDWTracker,
) -> bool:
    """Contabiliza duracao via RPC atomica no Master e cancela lotes CSV do cliente ao atingir 100%."""
    if not cid:
        return False
    master_db = get_supabase_master()
    dur_sec = 0
    if duration_ms is not None:
        try:
            dur_sec = max(0, int(round(float(duration_ms) / 1000.0)))
        except (ValueError, TypeError):
            dur_sec = 0

    step_min_id = tracker.start_step("post_call_update_client_minutes", {
        "client_id": str(cid),
        "call_id": call_id,
        "duration_ms": duration_ms,
        "duration_seconds": dur_sec,
    })
    try:
        rpc_res = master_db.rpc(
            "record_call_duration_and_check_quota",
            {
                "p_client_id": str(cid),
                "p_call_id": str(call_id or ""),
                "p_duration_seconds": dur_sec,
            },
        ).execute()
        data = rpc_res.data if isinstance(rpc_res.data, dict) else (rpc_res.data[0] if isinstance(rpc_res.data, list) and rpc_res.data else {})
        is_paused = bool(data.get("calls_paused_by_quota"))
        just_exceeded = bool(data.get("just_exceeded"))

        if just_exceeded:
            pre_call_url = settings.PRE_CALL_PROCESSING_URL or "https://call-github.bkpxmb.easypanel.host/webhook"
            if pre_call_url.endswith("/trigger"):
                cancel_url = pre_call_url[:-len("/trigger")] + "/webhook/csv/cancel"
            elif pre_call_url.endswith("/webhook"):
                cancel_url = pre_call_url + "/csv/cancel"
            else:
                cancel_url = pre_call_url.rstrip("/") + "/webhook/csv/cancel"

            api_key = os.getenv("WEBHOOK_API_KEY") or ""
            headers = {"X-API-Key": api_key} if api_key else {}
            try:
                async with httpx.AsyncClient(timeout=10.0) as http_client:
                    cancel_resp = await http_client.post(
                        cancel_url,
                        data={"client_id": str(cid)},
                        headers=headers,
                    )
                    data["csv_cancel_status"] = cancel_resp.status_code
            except Exception as cancel_err:
                data["csv_cancel_error"] = str(cancel_err)

        tracker.finish_step_success(step_min_id, data)
        return is_paused
    except Exception as min_err:
        tracker.finish_step_error(step_min_id, str(min_err))
        return False


async def run_webhook_ligacao_workflow(
    tenant_db: Client,
    client_config: Dict[str, Any],
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Workflow 1: Ponto de entrada mestre pós-chamada.
    Ingere dados brutos na tabela Retell_calls_Mindflow e efetua o roteamento inicial.
    """
    tracker = EDWTracker(tenant_db, "post_call_webhook_ligacao")
    execution_id = tracker.start_execution(payload)

    try:
        call_obj = payload.get("call", {})
        event_type = payload.get("event")
        call_id = call_obj.get("call_id")
        to_number = call_obj.get("to_number")
        from_number = call_obj.get("from_number")
        agent_id = call_obj.get("agent_id")
        agent_name = call_obj.get("agent_name")
        agent_version = call_obj.get("agent_version")
        disconnection_reason = call_obj.get("disconnection_reason")
        transcript = call_obj.get("transcript")
        recording_url = call_obj.get("recording_url")
        call_status = call_obj.get("call_status")

        dynamic_vars = call_obj.get("retell_llm_dynamic_variables", {})
        nome = dynamic_vars.get("nome") or dynamic_vars.get("customer_name") or ""
        email = dynamic_vars.get("email") or ""

        # Step 1: Raw Ingestion into Retell_calls_Mindflow
        step1_id = tracker.start_step("raw_ingestion", input_data={"call_id": call_id, "event": event_type})

        duration_ms_raw = call_obj.get("duration_ms")
        duracao_sec_str = None
        if duration_ms_raw is not None:
            try:
                duracao_sec_str = str(round(float(duration_ms_raw) / 1000.0, 3))
            except (ValueError, TypeError):
                duracao_sec_str = None

        row_data = {
            "call_id": call_id,
            "to_number": to_number,
            "from_number": from_number,
            "agent_id": agent_id,
            "agent_name": agent_name,
            "agent_version": agent_version,
            "disconnection_reason": disconnection_reason,
            "transcript": transcript,
            "recording_url": recording_url,
            "status": call_status,
            "Nome": nome,
            "Email": email,
            "data": payload.get("timestamp") or str(call_obj.get("start_timestamp", "")),
            "Duracao": duracao_sec_str
        }

        # Check if call_id exists to update or insert
        existing = tenant_db.table("Retell_calls_Mindflow") \
            .select("id") \
            .eq("call_id", call_id) \
            .execute()

        if existing.data:
            tenant_db.table("Retell_calls_Mindflow").update(row_data).eq("call_id", call_id).execute()
        else:
            tenant_db.table("Retell_calls_Mindflow").insert(row_data).execute()

        tracker.finish_step_success(step1_id, {"status": "ingested", "call_id": call_id})

        # Step 2: Route Decision following n8n Workflow Logic
        call_predict_enabled = bool(
            client_config.get("call_predict_enabled") or client_config.get("Call_predict")
        )
        step2_id = tracker.start_step("route_decision", input_data={"call_predict_enabled": call_predict_enabled, "event": event_type, "disconnection_reason": disconnection_reason})

        routed_action = None

        # n8n Node: Evento (Switch: call_ended vs call_analyzed)
        if event_type == "call_ended":
            # Atualiza circuit breaker no Redis e dispara fallback reativo se aplicável
            try:
                fallback_from = os.getenv("fallback_from_number") or os.getenv("FALLBACK_FROM_NUMBER")
                reasons_raw = os.getenv(
                    "fallback_disconnection_reasons",
                    "user_declined,telephony_provider_permission_denied,telephony_provider_unavailable,dial_failed,error_retell",
                )
                fallback_reasons = {r.strip() for r in reasons_raw.split(",") if r.strip()}
                threshold = int(os.getenv("fallback_circuit_breaker_threshold", "10"))
                ttl_sec = int(os.getenv("fallback_circuit_breaker_ttl_seconds", "1800"))
                redis_url = os.getenv("REDIS_URL")

                if redis_url and from_number:
                    import redis.asyncio as aioredis
                    r_client = aioredis.from_url(redis_url, decode_responses=True)
                    if call_status == "ended" and (call_obj.get("duration_ms") or 0) > 0:
                        await r_client.delete(f"trunk:fail:{from_number}")
                    elif call_status == "not_connected" and disconnection_reason in fallback_reasons:
                        fails = await r_client.incr(f"trunk:fail:{from_number}")
                        await r_client.expire(f"trunk:fail:{from_number}", ttl_sec)
                        if fails >= threshold and fallback_from and from_number != fallback_from:
                            await r_client.set(f"trunk:circuit_open:{from_number}", "1", ex=ttl_sec)
                    await r_client.aclose()
                elif from_number:
                    now_mono = time.monotonic()
                    if call_status == "ended" and (call_obj.get("duration_ms") or 0) > 0:
                        _local_trunk_fails.pop(from_number, None)
                    elif call_status == "not_connected" and disconnection_reason in fallback_reasons:
                        prev_count, exp_at = _local_trunk_fails.get(from_number, (0, 0.0))
                        fails = (prev_count + 1) if now_mono < exp_at else 1
                        _local_trunk_fails[from_number] = (fails, now_mono + ttl_sec)
                        if fails >= threshold and fallback_from and from_number != fallback_from:
                            _local_circuit_open[from_number] = now_mono + ttl_sec

                already_fallback = bool((call_obj.get("metadata") or {}).get("is_fallback"))
                if (
                    call_status == "not_connected"
                    and disconnection_reason in fallback_reasons
                    and fallback_from
                    and from_number != fallback_from
                    and not already_fallback
                ):
                    fb_url = settings.PRE_CALL_PROCESSING_URL
                    if fb_url.endswith("/trigger"):
                        fb_url = fb_url[:-len("/trigger")] + "/webhook"
                    original_prompt_id = str(
                        (call_obj.get("metadata") or {}).get("Prompt_id")
                        or dynamic_vars.get("prompt_id")
                        or client_config.get("prompt_id")
                        or "24"
                    )
                    async with httpx.AsyncClient() as fb_client:
                        fb_headers = {}
                        api_key_fb = os.getenv("WEBHOOK_API_KEY")
                        if api_key_fb:
                            fb_headers["x-api-key"] = api_key_fb
                        fb_resp = await fb_client.post(
                            fb_url,
                            headers=fb_headers,
                            json={
                                "numero": to_number,
                                "nome": nome or "Lead",
                                "email": email or ".",
                                "agent_id": call_obj.get("agent_id"),
                                "client_id": client_config.get("client_id"),
                                "Prompt_id": original_prompt_id,
                                "workflow_name": "pre_call_processing",
                                "execution_id": execution_id,
                                "from_number": fallback_from,
                                "metadata": {
                                    "is_fallback": True,
                                    "original_call_id": call_obj.get("call_id"),
                                    "original_from_number": from_number,
                                    "Prompt_id": original_prompt_id,
                                },
                            },
                            timeout=10.0,
                        )
                        if fb_resp.status_code not in (200, 201, 202):
                            print(f"Aviso: fallback retornou {fb_resp.status_code}: {fb_resp.text}", flush=True)
                        else:
                            print(f"Fallback de tronco acionado ({from_number} -> {fallback_from}) para call_id={call_id} status={fb_resp.status_code}", flush=True)
            except Exception as fb_err:
                print(f"Aviso: erro no fallback de tronco: {fb_err}")

            # Contabilizar minutos via RPC atomica com deduplicacao por call_id
            cid = client_config.get("client_id") if client_config else None
            is_quota_paused = await _record_call_quota_and_cancel_csv(
                cid, call_id, call_obj.get("duration_ms"), tracker
            )
            if is_quota_paused:
                routed_action = "aborted_quota_exceeded"
                tracker.finish_step_success(step2_id, {"routed_to": routed_action, "reason": "quota_exceeded"})
                tracker.finish_execution_success({"status": "completed", "route": routed_action})
                return {"status": "completed", "execution_id": execution_id, "route": routed_action}

            # n8n Node: Tipo de erro (dial_failed, dial_busy, inactivity, etc.)
            # Check unique attempts in the same hour (< 3 attempts?)
            one_hour_ago = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()

            attempts_res = tenant_db.table("Retell_calls_Mindflow") \
                .select("id, call_id") \
                .eq("to_number", to_number) \
                .gte("created_at", one_hour_ago) \
                .execute()

            rows_data = attempts_res.data or []
            distinct_call_ids = {r.get("call_id") for r in rows_data if r.get("call_id")}
            attempts_count = len(distinct_call_ids) if distinct_call_ids else len(rows_data)

            if attempts_count < 3:
                # Retentativa (Wait 5 min or default delay)
                routed_action = "post_call_retentativa"
                tracker.finish_step_success(step2_id, {"routed_to": routed_action, "reason": "call_ended_retrial", "attempts_count": attempts_count})
                
                delay_sec = int(client_config.get("retry_delay_seconds") or 300)
                retry_payload = {**payload, "delay_seconds": delay_sec}
                retentativa_res = await run_retentativa_workflow(tenant_db, client_config, retry_payload, execution_id)
                
                tracker.finish_execution_success({"status": "completed", "route": routed_action, "result": retentativa_res})
                return {"status": "completed", "execution_id": execution_id, "route": routed_action}
            else:
                if call_predict_enabled:
                    lock = _call_predict_locks.setdefault(to_number, asyncio.Lock())
                    async with lock:
                        # Idempotency check: avoid triggering call_predict more than once per hour for the same number
                        recent_cp = tenant_db.table("workflow_executions") \
                            .select("id, output_data") \
                            .eq("workflow_name", "post_call_webhook_ligacao") \
                            .eq("status", "SUCCESS") \
                            .gte("created_at", one_hour_ago) \
                            .execute()
                        already_triggered = any(
                            isinstance(r.get("output_data"), dict)
                            and r["output_data"].get("route") == "call_predict_microservice"
                            and r["output_data"].get("to_number") == to_number
                            for r in (recent_cp.data or [])
                        )
                        if already_triggered:
                            routed_action = "call_predict_already_triggered"
                            tracker.finish_step_success(step2_id, {"routed_to": routed_action, "attempts_count": attempts_count})
                            tracker.finish_execution_success({"status": "completed", "route": routed_action, "to_number": to_number})
                            return {"status": "completed", "execution_id": execution_id, "route": routed_action}

                        routed_action = "call_predict_microservice"
                        tracker.finish_step_success(step2_id, {"routed_to": routed_action, "attempts_count": attempts_count})

                        call_predict_url = client_config.get("call_predict_url") or "https://call-predict-github.bkpxmb.easypanel.host/webhook/predict"
                        dyn_vars = call_obj.get("retell_llm_dynamic_variables") or {}
                        resolved_agent_id = (
                            client_config.get("agent_id")
                            or client_config.get("agent_id_ligacao_whatsapp")
                            or call_obj.get("agent_id")
                            or ""
                        )
                        cp_payload = {
                            "numero": to_number,
                            "agent_id": resolved_agent_id,
                            "nome": dyn_vars.get("nome") or "Lead",
                            "email": dyn_vars.get("email") or ".",
                            "Prompt_id": str(client_config.get("prompt_id") or dyn_vars.get("prompt_id") or ""),
                            "empresa": client_config.get("client_name") or "",
                            "segmento": client_config.get("client_name") or "",
                            "contexto": dyn_vars.get("contexto") or "Reagendamento automático via call_predict após 3 tentativas"
                        }
                        try:
                            async with httpx.AsyncClient() as http_client:
                                cp_resp = await http_client.post(call_predict_url, json=cp_payload, timeout=15.0)
                                if cp_resp.status_code >= 400:
                                    err_msg = f"call_predict HTTP {cp_resp.status_code}: {cp_resp.text}"
                                    tracker.finish_execution_failed(err_msg)
                                    return {"status": "failed", "execution_id": execution_id, "route": routed_action, "error": err_msg}
                                cp_result = cp_resp.json()
                        except Exception as cp_err:
                            err_msg = f"call_predict request error: {str(cp_err)}"
                            tracker.finish_execution_failed(err_msg)
                            return {"status": "failed", "execution_id": execution_id, "route": routed_action, "error": err_msg}

                        tracker.finish_execution_success({"status": "completed", "route": routed_action, "to_number": to_number, "call_predict_result": cp_result})
                        return {"status": "completed", "execution_id": execution_id, "route": routed_action}
                else:
                    routed_action = "max_attempts_reached"
                    tracker.finish_step_success(step2_id, {"routed_to": routed_action, "attempts_count": attempts_count})
                    tracker.finish_execution_success({"status": "completed", "route": routed_action})
                    return {"status": "completed", "execution_id": execution_id, "route": routed_action}

        elif event_type == "call_analyzed":
            # Garante contabilizacao por delta caso call_ended tenha chegado com 0s ou falhado
            cid = client_config.get("client_id") if client_config else None
            if call_obj.get("duration_ms") is not None:
                is_quota_paused = await _record_call_quota_and_cancel_csv(
                    cid, call_id, call_obj.get("duration_ms"), tracker
                )
            else:
                is_quota_paused = bool(client_config.get("calls_paused_by_quota")) if client_config else False

            if is_quota_paused:
                routed_action = "aborted_quota_exceeded"
                tracker.finish_step_success(step2_id, {"routed_to": routed_action, "reason": "quota_exceeded"})
                tracker.finish_execution_success({"status": "completed", "route": routed_action})
                return {"status": "completed", "execution_id": execution_id, "route": routed_action}

            # n8n Node: If (voicemail_reached)
            is_voicemail = (disconnection_reason == "voicemail_reached") or bool(call_obj.get("call_analysis", {}).get("in_voicemail"))
            
            if is_voicemail:
                routed_action = "post_call_retentativa"
                tracker.finish_step_success(step2_id, {"routed_to": routed_action, "reason": "voicemail_reached"})
                delay_sec = int(client_config.get("retry_delay_seconds") or 300)
                retry_payload = {**payload, "delay_seconds": delay_sec}
                retentativa_res = await run_retentativa_workflow(tenant_db, client_config, retry_payload, execution_id)
                tracker.finish_execution_success({"status": "completed", "route": routed_action, "result": retentativa_res})
                return {"status": "completed", "execution_id": execution_id, "route": routed_action}

            # n8n Node: If1 (transcript exists)
            has_transcript = bool(transcript and len(transcript.strip()) > 0)
            if has_transcript:
                routed_action = "post_call_analysis_ai"
                tracker.finish_step_success(step2_id, {"routed_to": routed_action})
                analysis_res = await run_call_analysis_workflow(tenant_db, client_config, payload, execution_id)
                tracker.finish_execution_success({"status": "completed", "route": routed_action, "result": analysis_res})
                return {"status": "completed", "execution_id": execution_id, "route": routed_action}
            else:
                # No transcript -> Route to retentativa
                routed_action = "post_call_retentativa"
                tracker.finish_step_success(step2_id, {"routed_to": routed_action, "reason": "no_transcript"})
                delay_sec = int(client_config.get("retry_delay_seconds") or 300)
                retry_payload = {**payload, "delay_seconds": delay_sec}
                retentativa_res = await run_retentativa_workflow(tenant_db, client_config, retry_payload, execution_id)
                tracker.finish_execution_success({"status": "completed", "route": routed_action, "result": retentativa_res})
                return {"status": "completed", "execution_id": execution_id, "route": routed_action}

        else:
            # Fallback for other events
            routed_action = "post_call_analysis_ai"
            tracker.finish_step_success(step2_id, {"routed_to": routed_action})
            analysis_res = await run_call_analysis_workflow(tenant_db, client_config, payload, execution_id)
            tracker.finish_execution_success({"status": "completed", "route": routed_action, "result": analysis_res})
            return {"status": "completed", "execution_id": execution_id, "route": routed_action}

    except Exception as e:
        error_msg = str(e)
        tracker.finish_execution_failed(error_msg)
        raise e

