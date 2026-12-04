<?php

namespace App\Mcp\Tools;

class GetContainerHealth extends ApplicationRuntimeTool
{
    protected string $name = 'get_container_health';

    protected string $description = 'Observe container state, health and restart count. Requires read:sensitive; no arbitrary shell or mutation.';

    protected string $view = 'health';
}
