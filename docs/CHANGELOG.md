# Changelog

## [2026-12-10] - Padronização de `Duracao` em segundos
- **O que mudou:** Convertido `call_obj["duration_ms"]` para segundos (`round(float(duration_ms) / 1000.0, 3)`) antes de gravar na coluna `Retell_calls_Mindflow.Duracao` em `src/workflows/webhook_ligacao.py` e `src/workflows/call_analysis.py`.
- **Motivo da mudança:** A coluna `Duracao` misturava segundos e milissegundos, causando inconsistências em dashboards e queries diretas no Supabase (enquanto `hub_backend` já espera segundos).
- **Usuário:** Ryan / Antigravity
