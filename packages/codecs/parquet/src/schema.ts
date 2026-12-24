import type { SchemaElement, SchemaTree } from 'hyparquet';

import { annotationIn, unknownAnnotation } from './annotation.ts';
import { DamagedParquetError, UnsupportedParquetError } from './errors.ts';
import { annotatedLeaf, plainLeaf } from './leaf-content.ts';
import type {
  ParquetField,
  ParquetType,
  PhysicalType,
} from './parquet-type.ts';
import {
  GroupReader,
  type LeafReader,
  ListReader,
  type ValueReader,
  WrapperReader,
} from './value-readers.ts';

// What an element of the schema holds.
interface Content {
  readonly type: ParquetType;
  readonly reader: ValueReader;
  // The element and those below it, as hyparquet reads them: with no annotation
  // but that of a text, and with its place in its group for a name. A place is
  // unique where a name may repeat or be __proto__.
  readonly elements: readonly SchemaElement[];
}

// A named value of the schema, with what reads it.
export interface SchemaField {
  readonly field: ParquetField;
  readonly reader: ValueReader;
  readonly elements: readonly SchemaElement[];
}

// Reads the schema of one file. The rules are those of the format:
// https://parquet.apache.org/docs/file-format/types/logicaltypes/
export class SchemaReader {
  readonly #path: string;

  constructor(path: string) {
    this.#path = path;
  }

  columns(root: SchemaTree): SchemaField[] {
    return root.children.map((column, place) => this.#field(column, place));
  }

  #field(tree: SchemaTree, place: number): SchemaField {
    const { name, repetition_type } = tree.element;
    const { type, reader, elements } = this.#content(tree, place);
    // A repeated field outside a LIST is a list that is never null, of
    // elements that are never null.
    if (repetition_type === 'REPEATED')
      return {
        field: {
          name,
          nullable: false,
          type: { kind: 'list', element: { name, nullable: false, type } },
        },
        reader: new ListReader(reader),
        elements,
      };
    return {
      field: { name, nullable: repetition_type === 'OPTIONAL', type },
      reader,
      elements,
    };
  }

  #content(tree: SchemaTree, place: number): Content {
    if (tree.children.length > 0) return this.#group(tree, place);
    const { type, reader } = this.#leaf(tree);
    return {
      type,
      reader,
      elements: [{ ...reader.storage(tree.element), name: String(place) }],
    };
  }

  #group(tree: SchemaTree, place: number): Content {
    const annotation = annotationIn(tree.element);
    if (annotation?.type === 'LIST') {
      const list = this.#list(tree, place);
      if (list !== undefined) return list;
    }
    if (annotation?.type === 'MAP') {
      const map = this.#map(tree, place);
      if (map !== undefined) return map;
    }
    const fields = this.#fields(tree);
    const group = {
      kind: annotation?.type === 'VARIANT' ? 'variant' : 'group',
      fields: fields.map(({ field }) => field),
    } as const;
    return {
      type:
        annotation === undefined || annotation.type === 'VARIANT'
          ? group
          : {
              kind: 'unknown',
              annotation: unknownAnnotation(annotation),
              type: group,
            },
      reader: new GroupReader(
        fields.map(({ field, reader }) => [field.name, reader]),
      ),
      elements: [
        groupElement(tree, place),
        ...fields.flatMap(({ elements }) => elements),
      ],
    };
  }

  // A row gives a group as an object, which holds one value for a name, and
  // loses a field named __proto__ when it is copied by assignment.
  #fields(tree: SchemaTree): SchemaField[] {
    const names = new Set<string>(['__proto__']);
    for (const { element } of tree.children) {
      if (names.has(element.name))
        throw new UnsupportedParquetError(
          this.#path,
          element.name === '__proto__'
            ? `the group ${tree.path.join('.')} has a field named __proto__`
            : `the group ${tree.path.join('.')} has two fields named ${element.name}`,
        );
      names.add(element.name);
    }
    return tree.children.map((child, place) => this.#field(child, place));
  }

  // Undefined for a group that is not a LIST of the format.
  #list(tree: SchemaTree, place: number): Content | undefined {
    const [repeated, ...others] = tree.children;
    if (repeated?.element.repetition_type !== 'REPEATED' || others.length > 0)
      return undefined;
    const [element] = repeated.children;
    if (element === undefined || isElement(repeated, element, tree)) {
      const content = this.#content(repeated, 0);
      return {
        type: {
          kind: 'list',
          element: {
            name: repeated.element.name,
            nullable: false,
            type: content.type,
          },
        },
        reader: new WrapperReader(new ListReader(content.reader)),
        elements: [groupElement(tree, place), ...content.elements],
      };
    }
    const { field, reader, elements } = this.#field(element, 0);
    return {
      type: { kind: 'list', element: field },
      reader: new WrapperReader(new ListReader(new WrapperReader(reader))),
      elements: [
        groupElement(tree, place),
        groupElement(repeated, 0),
        ...elements,
      ],
    };
  }

  // Undefined for a group that is not a MAP of the format, and for a MAP with
  // no value, whose entries are its keys.
  #map(tree: SchemaTree, place: number): Content | undefined {
    const [entry, ...others] = tree.children;
    if (entry?.element.repetition_type !== 'REPEATED' || others.length > 0)
      return undefined;
    const [keyTree, valueTree, ...rest] = entry.children;
    if (keyTree === undefined || valueTree === undefined || rest.length > 0)
      return undefined;
    const key = this.#field(keyTree, 0);
    const value = this.#field(valueTree, 1);
    return {
      type: { kind: 'map', key: key.field, value: value.field },
      reader: new WrapperReader(
        new ListReader(
          new GroupReader([
            ['key', key.reader],
            ['value', value.reader],
          ]),
        ),
      ),
      elements: [
        groupElement(tree, place),
        groupElement(entry, 0),
        ...key.elements,
        ...value.elements,
      ],
    };
  }

  #leaf(tree: SchemaTree): {
    readonly type: ParquetType;
    readonly reader: LeafReader;
  } {
    const annotation = annotationIn(tree.element);
    const physical = this.#physical(tree);
    const plain = plainLeaf(physical);
    if (annotation === undefined) return plain;
    return (
      annotatedLeaf(annotation, physical) ?? {
        type: {
          kind: 'unknown',
          annotation: unknownAnnotation(annotation),
          type: plain.type,
        },
        reader: plain.reader,
      }
    );
  }

  #physical({ element, path }: SchemaTree): PhysicalType {
    const { type, type_length: length } = element;
    if (type === undefined)
      throw new UnsupportedParquetError(
        this.#path,
        `${path.join('.')} has no physical type that hyparquet knows`,
      );
    if (type !== 'FIXED_LEN_BYTE_ARRAY') return { name: type };
    if (length === undefined)
      throw new DamagedParquetError(
        this.#path,
        null,
        `${path.join('.')} is a FIXED_LEN_BYTE_ARRAY of no length`,
      );
    return { name: type, length };
  }
}

function groupElement(tree: SchemaTree, place: number): SchemaElement {
  return {
    name: String(place),
    repetition_type: tree.element.repetition_type,
    num_children: tree.element.num_children,
  };
}

// Whether the repeated group of a LIST is itself the element, and not a wrapper
// around it, by the rules for the lists of old writers:
// https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#backward-compatibility-rules
function isElement(
  repeated: SchemaTree,
  field: SchemaTree,
  list: SchemaTree,
): boolean {
  return (
    repeated.children.length > 1 ||
    field.element.repetition_type === 'REPEATED' ||
    repeated.element.name === 'array' ||
    repeated.element.name === `${list.element.name}_tuple`
  );
}
