<?php
global $wpdb;
$p = json_decode(file_get_contents('php://stdin'), true);
mysqli_report(MYSQLI_REPORT_ERROR | MYSQLI_REPORT_STRICT);
$c = $wpdb->dbh;
function row_identifier($name) {
    if (!is_string($name) || !preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/D', $name)) {
        throw new RuntimeException('INVALID_IDENTIFIER');
    }
    return chr(96).$name.chr(96);
}
function row_query($c, $sql, $args) {
    $stmt = $c->prepare($sql);
    if ($args) {
        $stmt->bind_param(str_repeat('s', count($args)), ...$args);
    }
    $stmt->execute();
    return $stmt;
}
function row_digest($row) {
    if ($row === null) return 'absent';
    ksort($row, SORT_STRING);
    return hash('sha256', serialize(array_map(static function ($v) {
        return $v === null ? null : (string)$v;
    }, $row)));
}
try {
    if (wp_get_environment_type() !== $p['environment']
        || rtrim((string)get_option('home'), '/') !== $p['origin']
        || hash('sha256', $c->query('SELECT DATABASE()')->fetch_row()[0]) !== $p['db']) {
        echo 'IDENTITY_MISMATCH'; return;
    }
    if ($p['operation'] === 'tables') {
        $names = row_query($c, "SELECT TABLE_NAME FROM information_schema.TABLES
            WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB'
            AND BINARY TABLE_NAME > BINARY ? ORDER BY BINARY TABLE_NAME LIMIT 101",
            [$p['after']])->get_result()->fetch_all(MYSQLI_NUM);
        $page = array_slice(array_column($names, 0), 0, 100);
        $tables = [];
        foreach ($page as $name) {
            if (in_array(strtolower($name), $p['excluded_tables'] ?? [], true)) continue;
            if (!preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/D', $name)) continue;
            $index = row_query($c, "SELECT COLUMN_NAME FROM information_schema.STATISTICS
                WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=BINARY ? AND INDEX_NAME='PRIMARY'
                ORDER BY SEQ_IN_INDEX", [$name])->get_result()->fetch_all(MYSQLI_NUM);
            $keys = array_column($index, 0);
            if ($keys && count(array_filter($keys, static function ($k) {
                return preg_match('/^[A-Za-z_][A-Za-z0-9_]{0,63}$/D', $k);
            })) === count($keys)) $tables[] = ['table'=>$name, 'primary_key'=>$keys];
        }
        echo json_encode(['tables'=>$tables, 'next_table'=>count($names)>100 ? end($page) : null], JSON_THROW_ON_ERROR);
        return;
    }
    $table = row_identifier($p['table']);
    $key = $p['key'];
    $columns = array_map('row_identifier', array_keys($key));
    $where = implode(' AND ', array_map(static function ($col) { return $col.'=?'; }, $columns));
    $c->begin_transaction();
    // Acquire a metadata lock before checking the engine and index definition.
    $c->query("SELECT 1 FROM $table LIMIT 0");
    $engine = row_query($c, 'SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?', [$p['table']])->get_result()->fetch_row();
    $pk = $c->query("SHOW INDEX FROM $table WHERE Key_name='PRIMARY'")->fetch_all(MYSQLI_ASSOC);
    $names = array_column($pk, 'Column_name');
    $conditions = [];
    $protectedArgs = [];
    foreach (($p['excluded'] ?? []) as $field => $blocked) {
        $col = row_identifier($field);
        $marks = implode(',', array_fill(0,count($blocked),'?'));
        $conditions[] = "($col IS NOT NULL AND $col IN ($marks))";
        $protectedArgs = array_merge($protectedArgs, $blocked);
    }
    $protected = implode(' OR ', $conditions);
    if ($p['operation'] === 'insert_missing') {
        if (($engine[0] ?? '') !== 'InnoDB' || count($key) !== 1) {
            $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return;
        }
        $indexRows = $c->query("SHOW INDEX FROM $table")->fetch_all(MYSQLI_ASSOC);
        $unique = [];
        foreach ($indexRows as $idx) {
            if (!(int)$idx['Non_unique']) $unique[$idx['Key_name']][] = $idx;
        }
        $valid = false;
        foreach ($unique as $parts) {
            if (count($parts) === 1 && $parts[0]['Column_name'] === array_key_first($key)
                && $parts[0]['Sub_part'] === null) $valid = true;
        }
        if (!$valid) { $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return; }
        $present = static function () use ($c, $table, $where, $key) {
            return (bool)row_query($c, "SELECT 1 FROM $table WHERE $where", array_values($key))->get_result()->fetch_row();
        };
        if ($present()) { $c->rollback(); echo 'ALREADY_PRESENT'; return; }
        $fields = $key + $p['values'];
        $cols = implode(',', array_map('row_identifier', array_keys($fields)));
        $marks = implode(',', array_fill(0,count($fields),'?'));
        try {
            row_query($c, "INSERT INTO $table ($cols) VALUES ($marks)", array_values($fields));
        } catch (mysqli_sql_exception $err) {
            $c->rollback();
            if ((int)$err->getCode() === 1062 && $present()) { echo 'ALREADY_PRESENT'; return; }
            throw $err;
        }
        if (!$present()) throw new RuntimeException();
        $c->commit(); echo 'INSERTED'; return;
    }
    if ($p['operation'] === 'page') {
        if (($engine[0] ?? '') !== 'InnoDB' || !$pk) { $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return; }
        usort($pk, static function ($a,$b) { return (int)$a['Seq_in_index'] <=> (int)$b['Seq_in_index']; });
        $names = array_column($pk, 'Column_name');
        $args = [];
        $cols = implode(',', array_map('row_identifier', $names));
        $filter = '';
        if ($key) {
            if (count($key) !== count($names) || array_diff($names, array_keys($key))) {
                $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return;
            }
            foreach ($names as $name) $args[] = $key[$name];
            $marks = implode(',', array_fill(0, count($names), '?'));
            $filter = " WHERE ($cols) > ($marks)";
        }
        if ($protected !== '') {
            $filter .= ($filter === '' ? ' WHERE ' : ' AND ')."NOT ($protected)";
            $args = array_merge($args, $protectedArgs);
        }
        $limit = (int)$p['limit'];
        $rows = row_query($c, "SELECT * FROM $table$filter ORDER BY $cols LIMIT ".($limit+1), $args)->get_result();
        $page = []; $last = null; $more = false;
        while ($row = $rows->fetch_assoc()) {
            if (count($page) === $limit) { $more = true; break; }
            $row = array_map(static function ($v) { return $v === null ? null : (string)$v; }, $row);
            $cursor = array_intersect_key($row, array_flip($names));
            $item = ['key'=>$cursor, 'digest'=>row_digest($row)];
            if ($p['include_values']) $item['values'] = array_diff_key($row, $cursor);
            $page[] = $item;
            if (strlen(json_encode($page, JSON_THROW_ON_ERROR)) > 900000) {
                array_pop($page);
                if (!$page) { $c->rollback(); echo 'ROW_TOO_LARGE'; return; }
                $more = true; break;
            }
            $last = $cursor;
        }
        $c->rollback();
        echo json_encode(['rows'=>$page, 'next_key'=>$more ? $last : null], JSON_THROW_ON_ERROR);
        return;
    }
    $provided = array_keys($key);
    sort($names, SORT_STRING);
    sort($provided, SORT_STRING);
    if (($engine[0] ?? '') !== 'InnoDB' || $names !== $provided) {
        $c->rollback(); echo 'TABLE_KEY_MISMATCH'; return;
    }
    $read = static function () use ($c, $table, $where, $key) {
        return row_query($c, "SELECT * FROM $table WHERE $where FOR UPDATE", array_values($key))->get_result()->fetch_assoc();
    };
    $isProtected = static function () use ($c, $table, $where, $key, $protected, $protectedArgs) {
        if ($protected === '') return false;
        return (bool)row_query($c, "SELECT 1 FROM $table WHERE $where AND ($protected) FOR UPDATE",
            array_merge(array_values($key), $protectedArgs))->get_result()->fetch_row();
    };
    $row = $read();
    if ($row !== null && $isProtected()) { $c->rollback(); echo 'ROW_EXCLUDED'; return; }
    if ($row !== null) foreach ($key as $name => $wanted) {
        if ((string)$row[$name] !== $wanted) { $c->rollback(); echo 'PRECONDITION_FAILED'; return; }
    }
    $before = row_digest($row);
    $op = $p['operation'];
    if ($op === 'inspect') { $c->rollback(); echo $before; return; }
    if ($before !== $p['expected'] || (($op === 'insert') !== ($row === null))) {
        $c->rollback(); echo 'PRECONDITION_FAILED'; return;
    }
    $values = $p['values'];
    foreach (array_change_key_case($key + $values, CASE_LOWER) as $field => $value) {
        $rules = array_change_key_case($p['excluded'] ?? [], CASE_LOWER);
        if ($value !== null && in_array($value, $rules[$field] ?? [], true)) {
            $c->rollback(); echo 'ROW_EXCLUDED'; return;
        }
    }
    if ($op === 'delete') {
        row_query($c, "DELETE FROM $table WHERE $where", array_values($key));
    } elseif ($op === 'insert') {
        $values = $key + $values;
        $cols = implode(',', array_map('row_identifier', array_keys($values)));
        $marks = implode(',', array_fill(0, count($values), '?'));
        row_query($c, "INSERT INTO $table ($cols) VALUES ($marks)", array_values($values));
    } else {
        $set = implode(',', array_map(static function ($k) { return row_identifier($k).'=?'; }, array_keys($values)));
        row_query($c, "UPDATE $table SET $set WHERE $where", array_merge(array_values($values), array_values($key)));
    }
    $after = $read();
    if ($after !== null && $isProtected()) { $c->rollback(); echo 'ROW_EXCLUDED'; return; }
    if (($op === 'delete') !== ($after === null)) throw new RuntimeException();
    if ($after !== null) foreach ($values as $k => $v) {
        if (!array_key_exists($k, $after) || ($after[$k] === null ? null : (string)$after[$k]) !== $v) throw new RuntimeException();
    }
    $digest = row_digest($after);
    $c->commit();
    echo $digest;
} catch (Throwable $e) {
    // Disconnect also rolls back any transaction still open.
    try { $c->rollback(); } catch (Throwable $ignored) {}
    echo 'OUTCOME_UNKNOWN';
}
