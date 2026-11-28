#!/usr/bin/env bash
# Rotación y limpieza automática (copytruncate) de logs de ATALA.ia, Webhook y ConnectionPool
# - Rota y comprime (.gz) cualquier log activo > 25 MB sin romper descriptores abiertos (systemd append)
# - Comprime logs diarios cerrados con más de 2 días de antigüedad
# - Elimina archivos .gz con más de 14 días de antigüedad
set -euo pipefail

MAX_BYTES=$((25 * 1024 * 1024))
RETENTION_DAYS=14
STAMP=$(date +"%Y%m%d-%H%M%S")

LOG_DIRS=(
  "/home/jcolinm/datos_mysql/DATOS/Sistema/ATALAia/logs"
  "/home/jcolinm/datos_mysql/DATOS/Sistema/Webhook/logs"
  "/home/jcolinm/datos_mysql/DATOS/Sistema/ConnectionPool/logs"
)

for dir in "${LOG_DIRS[@]}"; do
  [ -d "$dir" ] || continue

  # 1. Rotar (copytruncate) logs activos > 25 MB
  while IFS= read -r -d '' f; do
    sz=$(stat -c%s "$f" 2>/dev/null || echo 0)
    if [ "$sz" -gt "$MAX_BYTES" ]; then
      base=$(basename "$f")
      arch="${dir}/${base}.${STAMP}.gz"
      gzip -c "$f" > "$arch" && truncate -s 0 "$f"
      echo "[ROTATE] $f ($((sz/1048576)) MB) -> $(basename "$arch")"
    fi
  done < <(find "$dir" -maxdepth 1 -type f -name "*.log" -print0)

  # 2. Comprimir logs diarios fechados (ej. webhook-YYYYMMDD.log) con >2 días
  while IFS= read -r -d '' f; do
    gzip -f "$f"
    echo "[GZIP] $(basename "$f")"
  done < <(find "$dir" -maxdepth 1 -type f -name "*-20*.log" -mtime +2 -print0)

  # 3. Eliminar archivos comprimidos .gz con >14 días
  find "$dir" -maxdepth 1 -type f -name "*.gz" -mtime +"$RETENTION_DAYS" -delete
done
