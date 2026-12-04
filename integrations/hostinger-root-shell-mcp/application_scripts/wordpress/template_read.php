<?php
global $wpdb;
$id = (int) getenv('MAD4B_TEMPLATE_ID');
if ($id < 1 || get_post_type($id) !== 'elementor_library') { echo 'NOT_TEMPLATE'; return; }
$rows = $wpdb->get_col($wpdb->prepare("SELECT SHA2(meta_value,256) FROM {$wpdb->postmeta} WHERE post_id=%d AND meta_key='_elementor_data' LIMIT 2",$id));
echo count($rows) === 1 ? $rows[0] : 'META_NOT_UNIQUE';
