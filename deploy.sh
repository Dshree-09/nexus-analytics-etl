#!/usr/bin/env bash
# =============================================================
# Nexus Analytics – One-Command Deploy Script
# Usage: ./deploy.sh [--rebuild] [--reset-db]
# =============================================================
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

log()  { echo -e "${CYAN}[NEXUS]${RESET} $*"; }
ok()   { echo -e "${GREEN}[  OK ]${RESET} $*"; }
warn() { echo -e "${YELLOW}[ WARN]${RESET} $*"; }
fail() { echo -e "${RED}[FAIL]${RESET} $*"; exit 1; }

REBUILD=false
RESET_DB=false

for arg in "$@"; do
  case $arg in
    --rebuild) REBUILD=true ;;
    --reset-db) RESET_DB=true ;;
  esac
done

# ── Banner ─────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}${CYAN}"
echo "  ███╗   ██╗███████╗██╗  ██╗██╗   ██╗███████╗"
echo "  ████╗  ██║██╔════╝╚██╗██╔╝██║   ██║██╔════╝"
echo "  ██╔██╗ ██║█████╗   ╚███╔╝ ██║   ██║███████╗"
echo "  ██║╚██╗██║██╔══╝   ██╔██╗ ██║   ██║╚════██║"
echo "  ██║ ╚████║███████╗██╔╝ ██╗╚██████╔╝███████║"
echo "  ╚═╝  ╚═══╝╚══════╝╚═╝  ╚═╝ ╚═════╝ ╚══════╝"
echo -e "${RESET}"
echo -e "  ${BOLD}Nexus Analytics – Production ETL Pipeline${RESET}"
echo ""

# ── Prereqs ───────────────────────────────────────────────────
log "Checking prerequisites …"
command -v docker        >/dev/null 2>&1 || fail "docker not found"
command -v docker-compose >/dev/null 2>&1 || \
  docker compose version  >/dev/null 2>&1 || fail "docker-compose not found"
ok "Docker available"

# ── Environment file ─────────────────────────────────────────
if [ ! -f .env ]; then
  log "Creating .env from template …"
  cp .env.example .env 2>/dev/null || cat > .env <<'EOF'
NEXUS_PG_HOST=postgres-dw
NEXUS_PG_USER=nexus
NEXUS_PG_PASS=nexus_pass
NEXUS_PG_DB=nexus_analytics
AIRFLOW_UID=50000
EOF
  ok ".env created"
fi

# ── Directories ───────────────────────────────────────────────
log "Ensuring required directories …"
mkdir -p airflow/logs airflow/plugins data/sample data/dq_reports
ok "Directories ready"

# ── Optional reset ────────────────────────────────────────────
if [ "$RESET_DB" = true ]; then
  warn "Resetting all data volumes …"
  docker compose down -v --remove-orphans 2>/dev/null || true
  ok "Volumes cleared"
fi

# ── Build images ──────────────────────────────────────────────
if [ "$REBUILD" = true ]; then
  log "Building Docker images (--no-cache) …"
  docker compose build --no-cache
else
  log "Building Docker images …"
  docker compose build
fi
ok "Images built"

# ── Spin up infrastructure ─────────────────────────────────────
log "Starting PostgreSQL containers …"
docker compose up -d postgres-airflow postgres-dw
log "Waiting for databases to be healthy …"
for i in $(seq 1 30); do
  if docker compose exec -T postgres-dw pg_isready -U nexus -d nexus_analytics >/dev/null 2>&1; then
    ok "Data warehouse is ready"
    break
  fi
  sleep 2
  if [ $i -eq 30 ]; then fail "Timed out waiting for postgres-dw"; fi
done

# ── Airflow init ──────────────────────────────────────────────
log "Initialising Airflow metadata database …"
docker compose up airflow-init
ok "Airflow init complete"

# ── Start remaining services ──────────────────────────────────
log "Starting Airflow webserver, scheduler & pgAdmin …"
docker compose up -d airflow-webserver airflow-scheduler pgadmin

# ── Wait for Airflow UI ───────────────────────────────────────
log "Waiting for Airflow UI …"
for i in $(seq 1 40); do
  if curl -s http://localhost:8080/health | grep -q '"status": "healthy"' 2>/dev/null; then
    ok "Airflow UI is healthy"
    break
  fi
  sleep 3
  if [ $i -eq 40 ]; then
    warn "Airflow health check timed out – check logs with: docker compose logs airflow-webserver"
  fi
done

# ── Generate sample data ──────────────────────────────────────
log "Generating 500K+ synthetic records …"
docker compose exec -T airflow-scheduler \
  python /opt/airflow/scripts/generate_data.py \
    --output /opt/airflow/data/sample \
    --orders 300000 \
    --customers 5000 \
    --inject-issues \
  && ok "Data generation complete" \
  || warn "Data generation failed – you can run it manually later"

# ── Trigger backfill ──────────────────────────────────────────
log "Triggering full backfill pipeline via Airflow …"
docker compose exec -T airflow-scheduler \
  airflow dags trigger nexus_backfill \
  && ok "Backfill DAG triggered" \
  || warn "Could not trigger backfill – trigger manually from the UI"

# ── Done ──────────────────────────────────────────────────────
echo ""
echo -e "${GREEN}${BOLD}╔═══════════════════════════════════════════════════╗"
echo -e "║        🚀  Nexus Analytics is LIVE!               ║"
echo -e "╠═══════════════════════════════════════════════════╣"
echo -e "║  Airflow UI    →  http://localhost:8080           ║"
echo -e "║  pgAdmin       →  http://localhost:5050           ║"
echo -e "║  DW Postgres   →  localhost:5432                  ║"
echo -e "║                                                   ║"
echo -e "║  Airflow creds :  admin / admin123                ║"
echo -e "║  pgAdmin creds :  admin@nexusanalytics.io / admin123║"
echo -e "║  DW creds      :  nexus / nexus_pass              ║"
echo -e "╚═══════════════════════════════════════════════════╝${RESET}"
echo ""
echo -e "  Monitor pipeline: ${CYAN}docker compose logs -f airflow-scheduler${RESET}"
echo -e "  Stop everything:  ${CYAN}docker compose down${RESET}"
echo ""
