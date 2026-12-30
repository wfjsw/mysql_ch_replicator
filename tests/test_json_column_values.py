import json

import pytest

from mysql_ch_replicator.converter import MysqlToClickhouseConverter
from mysql_ch_replicator.table_structure import TableField, TableStructure


@pytest.mark.parametrize('value, expected', [
    ('{"a": "\u4f60", "b": [1, null]}'.encode('utf-8'), '{"a": "\u4f60", "b": [1, null]}'),
    (None, None),
    ('{"a": 1}', '{"a": 1}'),
    ({b'a': [1, b'x']}, json.dumps({'a': [1, 'x']})),
], ids=['mariadb bytes', 'null', 'str', 'mysql dict'])
def test_json_column_value(value, expected):
    structure = TableStructure()
    structure.table_name = 'test_table'
    structure.primary_keys = ['id']
    structure.fields = [TableField(name='id', field_type='int'), TableField(name='payload', field_type='json')]
    structure.preprocess()

    record = MysqlToClickhouseConverter().convert_record(
        (1, value), ['int', 'json'], ['Int32', 'Nullable(String)'], structure, only_primary=False,
    )

    assert record == (1, expected)
