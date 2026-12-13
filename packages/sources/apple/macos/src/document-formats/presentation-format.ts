import { PackageFormat } from './package-format.ts';

// A PowerPoint presentation: the text of its slides and their notes, and its
// pictures, which an ImageFormat reads. The layouts and masters, whose text is
// placeholder prompts such as 'Click to edit Master title style', the theme,
// the document properties and the relationships are left out.
export class PresentationFormat extends PackageFormat {
  readonly identity = 'presentation-v1';
  protected override readonly extensions = ['pptx'];
  protected override readonly content = [
    'ppt/slides/slide*.xml',
    'ppt/notesSlides/notesSlide*.xml',
    'ppt/media/**',
  ];
}
