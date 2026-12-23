import { TreeDataNode } from 'antd';
import { parseTreeKey, treeKey, updateEntityTreeData } from './schemaBrowser';

describe('tree keys', () => {
  it.each([
    [['team:blue'], undefined],
    [['team:blue', 'sch:ema'], undefined],
    [['team:blue', 'sch:ema'], 'tables'],
    [['team:blue', 'sch:ema', 'ta:ble'], 'volumes'],
    [['a%41', 'b#1', 'c?d'], 'functions'],
  ])('reads back %j with type %s', (names, type) => {
    const key = type ? treeKey(names, type) : treeKey(names);
    expect(parseTreeKey(key)).toEqual({ names, type });
  });

  it('fills the entity list of a schema whose names contain a colon', () => {
    const treeData: TreeDataNode[] = [
      {
        key: treeKey(['team:blue']),
        children: [
          {
            key: treeKey(['team:blue', 'sch:ema']),
            children: [{ key: treeKey(['team:blue', 'sch:ema'], 'tables') }],
          },
        ],
      },
    ];

    const [catalog] = updateEntityTreeData({
      treeData,
      entityToExpand: {
        catalog: 'team:blue',
        schema: 'sch:ema',
        type: 'tables',
      },
      entityList: [
        { catalog_name: 'team:blue', schema_name: 'sch:ema', name: 'ta:ble' },
      ] as any,
    });

    const [table] = catalog.children![0].children![0].children!;
    expect(parseTreeKey(table.key as string)).toEqual({
      names: ['team:blue', 'sch:ema', 'ta:ble'],
      type: 'tables',
    });
  });
});
