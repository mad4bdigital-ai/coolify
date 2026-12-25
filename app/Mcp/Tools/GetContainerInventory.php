<?php

namespace App\Mcp\Tools;

class GetContainerInventory extends ApplicationRuntimeTool
{
    protected string $name = 'get_container_inventory';

    protected string $description = 'Observe exact application container identities and state. Requires read:sensitive; no arbitrary shell or mutation.';

    protected string $view = 'inventory';
}
