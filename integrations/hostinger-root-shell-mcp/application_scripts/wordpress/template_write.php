<?php
global $wpdb;
$p = json_decode(file_get_contents('php://stdin'), true);
if (!is_array($p) || !isset($p['post_id'],$p['old'],$p['new'],$p['value'],$p['db'],$p['origin'])) { echo 'INVALID_INPUT'; return; }
$id = (int)$p['post_id'];
if (wp_get_environment_type() !== $p['environment'] || rtrim((string)get_option('home'),'/') !== $p['origin']
 || !hash_equals($p['db'],hash('sha256',(string)$wpdb->get_var('SELECT DATABASE()')))
 || get_post_type($id) !== 'elementor_library') { echo 'IDENTITY_MISMATCH'; return; }
if (!is_string($p['value']) || !hash_equals($p['new'],hash('sha256',$p['value']))) { echo 'PAYLOAD_MISMATCH'; return; }
$rows = $wpdb->get_results($wpdb->prepare("SELECT meta_id,SHA2(meta_value,256) AS digest FROM {$wpdb->postmeta} WHERE post_id=%d AND meta_key='_elementor_data' LIMIT 2",$id),ARRAY_A);
if (count($rows) !== 1) { echo 'META_NOT_UNIQUE'; return; }
if (hash_equals($p['new'],$rows[0]['digest'])) { echo 'ALREADY_APPLIED'; return; }
if (!hash_equals($p['old'],$rows[0]['digest'])) { echo 'PRECONDITION_FAILED'; return; }
$n = $wpdb->query($wpdb->prepare("UPDATE {$wpdb->postmeta} SET meta_value=%s WHERE meta_id=%d AND post_id=%d AND meta_key='_elementor_data' AND SHA2(meta_value,256)=%s",$p['value'],(int)$rows[0]['meta_id'],$id,$p['old']));
if ($n !== 1) { echo 'CAS_NOT_APPLIED'; return; }
wp_cache_delete($id,'post_meta');
$rows = $wpdb->get_col($wpdb->prepare("SELECT SHA2(meta_value,256) FROM {$wpdb->postmeta} WHERE post_id=%d AND meta_key='_elementor_data' LIMIT 2",$id));
echo count($rows) === 1 && hash_equals($p['new'],$rows[0]) ? 'APPLIED_VERIFIED' : 'READBACK_UNCERTAIN';
