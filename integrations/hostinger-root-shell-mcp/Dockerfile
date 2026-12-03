FROM python:3.12-slim-bookworm
RUN apt-get update \
    && apt-get install -y --no-install-recommends openssh-client ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir "mcp>=1.12,<2.0"
WORKDIR /app
COPY server.py transport_diagnostics.py request_inspection.py cache_budget.py registry.py providers.py hostinger_gateway.py hostinger_api.py browser_bridge.py browser_extension_bridge.py ssh_binding.py remote_transport.py sql_artifact_transport.py batch_reconciliation.py chunk_transport.py media_reconciliation.py shell_jobs.py evidence_runtime_checkpoint.py evidence_read_pairing.py store_events.py adaptive_workflow.py native_operations.py application_operations.py readback_operations.py wordpress_scripts.py remote_resources.py coolify_provider.py /app/
COPY application_scripts/wordpress/ /app/application_scripts/wordpress/
COPY infrastructure-registry.example.json /app/infrastructure-registry.json
EXPOSE 8000
CMD ["python", "/app/server.py"]
