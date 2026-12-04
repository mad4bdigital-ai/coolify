<?php

namespace App\Mcp\Tools;

class GetContainerRouting extends ApplicationRuntimeTool
{
    protected string $name = 'get_container_routing';

    protected string $description = 'Observe Traefik enabled flag, selected network and numeric backend ports. Requires read:sensitive; no arbitrary shell or mutation.';

    protected string $view = 'routing';
}
