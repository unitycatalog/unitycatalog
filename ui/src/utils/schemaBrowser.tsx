import { TreeDataNode } from 'antd';
import { TableInterface } from '../hooks/tables';
import { VolumeInterface } from '../hooks/volumes';
import { FunctionInterface } from '../hooks/functions';
import {
  DeploymentUnitOutlined,
  FolderOutlined,
  FunctionOutlined,
  TableOutlined,
} from '@ant-design/icons';
import { ModelInterface } from '../hooks/models';

/**
 * Builds a tree node key: the node's names joined with `.`, then its type
 * suffixes after `:`, such as `catalog.schema:tables`. A name can contain `:`
 * but not `.`, so each name is encoded and both separators stay unambiguous.
 */
export function treeKey(
  names: (string | undefined)[],
  ...suffixes: string[]
): string {
  const fullName = names.map((name) => encodeURIComponent(String(name)));
  return [fullName.join('.'), ...suffixes].join(':');
}

/** Splits a key built by {@link treeKey} back into its names and type. */
export function parseTreeKey(key: string): { names: string[]; type?: string } {
  const [fullName, type] = key.split(':');
  return { names: fullName.split('.').map(decodeURIComponent), type };
}

export function updateEntityTreeData({
  treeData,
  entityToExpand,
  entityList,
}: {
  treeData: TreeDataNode[];
  entityToExpand: { catalog: string; schema: string; type: string };
  entityList: (
    | TableInterface
    | VolumeInterface
    | FunctionInterface
    | ModelInterface
  )[];
}) {
  const { catalog, schema, type } = entityToExpand;
  const catalogNode = treeData.find(({ key }) => key === treeKey([catalog]));
  const schemaNode = catalogNode?.children?.find(
    ({ key }) => key === treeKey([catalog, schema]),
  );
  const entitiesNode = schemaNode?.children?.find(
    ({ key }) => key === treeKey([catalog, schema], type),
  );

  if (entitiesNode) {
    entitiesNode.children = entityList?.length
      ? entityList.map(({ catalog_name, schema_name, name }) => ({
          title: (
            <>
              {type === 'functions' ? (
                <FunctionOutlined />
              ) : type === 'volumes' ? (
                <FolderOutlined />
              ) : type === 'registered_models' ? (
                <DeploymentUnitOutlined />
              ) : (
                <TableOutlined />
              )}{' '}
              {name}
            </>
          ),
          key: treeKey([catalog_name, schema_name, name], type),
          isLeaf: true,
        }))
      : [
          {
            title: `No ${type} found`,
            key: treeKey([catalog, schema], type, 'no-data'),
            isLeaf: true,
            style: { color: 'gray' },
            selectable: false,
          },
        ];
  }

  return [...treeData];
}
