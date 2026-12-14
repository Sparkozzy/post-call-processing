# Changelog - post-call-processing


## [2026-12-14] - Padronização de Health Checks (/health/live, /health/ready) e Heartbeat ARQ
- **O que mudou:**
  - Adicionados endpoints padronizados `GET /health/live` e `GET /health/ready` na API FastAPI.
  - Nos serviços com Worker ARQ, adicionado `cron_job` a cada 30s gravando `worker:heartbeat:<service>` no Redis (TTL 90s).
- **Motivo:** Permitir monitoramento profundo de APIs, Redis e Workers ARQ pelo `mindflow_sentinel`.
- **Usuário:** Ryan Ferrari (via Antigravity).

## [2026-12-14] - Observabilidade Sentinela e Healthcheck Real
- **O que mudou:** Adicionado global exception handler (_notify_sentinel) e checagem real do Supabase no /health/ready (retornando 503 em falha).
- **Motivo:** Garantir observabilidade real de dependÃªncias e notificaÃ§Ã£o imediata ao Sentinela em erros 500.
- **UsuÃ¡rio:** Ryan (via Antigravity)

