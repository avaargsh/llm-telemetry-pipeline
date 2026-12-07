# The HTTP health endpoint can be ready before dashboard provisioning finishes.
# Retry only a missing dashboard; authentication and other failures are terminal.
fetch_provisioned_dashboard() {
  local uid="$1" output="$2" status attempt
  for ((attempt=1; attempt<=30; attempt++)); do
    if ! status=$(curl -sS --connect-timeout 2 --max-time 5 \
      -u "$GRAFANA_ADMIN_USER:$GRAFANA_ADMIN_PASSWORD" \
      -o "$output" -w '%{http_code}' \
      "http://127.0.0.1:13000/api/dashboards/uid/$uid"); then
      echo "Grafana dashboard request failed" >&2
      return 1
    fi
    case "$status" in
      200) return 0 ;;
      404) if ((attempt < 30)); then sleep 2; fi ;;
      *) echo "Grafana dashboard returned HTTP $status" >&2; return 1 ;;
    esac
  done
  echo "Grafana dashboard provisioning timeout" >&2
  return 1
}
