<?php

namespace App\Mcp\Tools;

class GetContainerNetworks extends ApplicationRuntimeTool
{
    protected string $name = 'get_container_networks';

    protected string $description = 'Observe actual application container network names, IDs and IP addresses. Requires read:sensitive; no arbitrary shell or mutation.';

    protected string $view = 'networks';
}
