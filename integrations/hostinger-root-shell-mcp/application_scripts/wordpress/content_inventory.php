<?php
global $wpdb;
$kind = getenv('MAD4B_INVENTORY_KIND');
$cursor = (int) getenv('MAD4B_INVENTORY_CURSOR');
$types = array(
    'queries' => array('table' => $wpdb->prefix . 'jet_post_types', 'status' => 'query'),
    'listings' => array('post_type' => 'jet-engine'),
    'filters' => array('post_type' => 'jet-smart-filters'),
    'elementor' => array('post_type' => 'elementor_library'),
);
if (!isset($types[$kind]) || $cursor < 0) { echo 'INVALID_REQUEST'; return; }
$items = array();
// Derive the batch size from live inventory cardinality. Aim for roughly
// twelve pages, with a conservative ceiling for DB and metadata reads.
if ($kind === 'queries') {
    $inventory_total = (int) $wpdb->get_var($wpdb->prepare(
        "SELECT COUNT(*) FROM `{$wpdb->prefix}jet_post_types` WHERE status=%s", 'query'
    ));
} else {
    $inventory_total = (int) $wpdb->get_var($wpdb->prepare(
        "SELECT COUNT(*) FROM {$wpdb->posts} WHERE post_type=%s", $types[$kind]['post_type']
    ));
}
$page_size = max(100, (int) ceil($inventory_total / 3));
$fetch_size = $page_size + 1;
if ($kind === 'queries') {
    $table = $types[$kind]['table'];
    if (!preg_match('/^[A-Za-z0-9_]+$/', $table)) { echo 'INVALID_TABLE'; return; }
    $rows = $wpdb->get_results($wpdb->prepare(
        "SELECT id, labels, args FROM `{$table}` WHERE status=%s AND id>%d ORDER BY id LIMIT %d",
        'query', $cursor, $fetch_size
    ), ARRAY_A);
    if (!is_array($rows)) { echo 'QUERY_READ_FAILED'; return; }
    $more = count($rows) > $page_size;
    $rows = array_slice($rows, 0, $page_size);
    foreach ($rows as $row) {
        $args = maybe_unserialize($row['args']);
        $labels = maybe_unserialize($row['labels']);
        $items[] = array(
            'id' => (int) $row['id'],
            'name' => is_array($labels) ? (string) ($labels['name'] ?? '') : '',
            'query_type' => is_array($args) ? (string) ($args['query_type'] ?? '') : '',
            'query_id' => is_array($args) ? (string) ($args['query_id'] ?? '') : '',
            'args_sha256' => hash('sha256', (string) $row['args']),
            'arg_keys' => is_array($args) ? array_keys($args) : array(),
        );
    }
} else {
    $post_type = $types[$kind]['post_type'];
    $rows = $wpdb->get_results($wpdb->prepare(
        "SELECT ID, post_title, post_status, post_name FROM {$wpdb->posts} WHERE post_type=%s AND ID>%d ORDER BY ID LIMIT %d",
        $post_type, $cursor, $fetch_size
    ), ARRAY_A);
    if (!is_array($rows)) { echo 'POST_READ_FAILED'; return; }
    $more = count($rows) > $page_size;
    $rows = array_slice($rows, 0, $page_size);
    foreach ($rows as $row) {
        $id = (int) $row['ID'];
        $meta = $wpdb->get_results($wpdb->prepare(
            "SELECT meta_key, meta_value FROM {$wpdb->postmeta} WHERE post_id=%d AND (meta_key LIKE %s OR meta_key LIKE %s OR meta_key LIKE %s) ORDER BY meta_id",
            $id, '\\_elementor\\_%', '\\_jet\\_%', '\\_smart\\_%'
        ), ARRAY_A);
        $digests = array();
        foreach ($meta as $m) {
            $digests[$m['meta_key']] = hash('sha256', (string) $m['meta_value']);
        }
        $items[] = array(
            'id' => $id, 'name' => $row['post_title'], 'slug' => $row['post_name'],
            'status' => $row['post_status'], 'meta_sha256' => $digests,
        );
    }
}
// Transport the complete page in bounded fragments; never discard a large row.
$payload = wp_json_encode(array(
    'kind' => $kind, 'inventory_total' => $inventory_total, 'items' => $items,
    'next_cursor' => $more && $rows ? (int) ($kind === 'queries' ? end($rows)['id'] : end($rows)['ID']) : null,
), JSON_UNESCAPED_UNICODE | JSON_INVALID_UTF8_SUBSTITUTE);
if (!is_string($payload)) { echo 'ENCODE_FAILED'; return; }
$offset = (int) getenv('MAD4B_INVENTORY_OFFSET');
$length = strlen($payload);
if ($offset < 0 || $offset >= max(1, $length)) { echo 'INVALID_OFFSET'; return; }
$fragment = substr($payload, $offset, 49152);
echo wp_json_encode(array(
    'offset' => $offset, 'total' => $length, 'sha256' => hash('sha256', $payload),
    'data' => base64_encode($fragment),
), JSON_UNESCAPED_UNICODE);

