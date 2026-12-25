<?php

namespace App\Mcp\Tools;

class GetProxyDiagnostics extends ApplicationRuntimeTool
{
    protected string $name = 'get_proxy_diagnostics';

    protected string $description = 'Compare actual application network membership with the Coolify Traefik proxy; no HTTP connectivity claim. Requires read:sensitive; no arbitrary shell or mutation.';

    protected string $view = 'proxy';
}
