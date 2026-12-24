import type { ListShape } from './list-shape.ts';
import type { OpenShape } from './open-shape.ts';
import type { ScalarShape } from './scalar-shape.ts';
import type { StructShape } from './struct-shape.ts';

export type NestedShape = ListShape | StructShape | OpenShape;

export type Shape = ScalarShape | NestedShape;
