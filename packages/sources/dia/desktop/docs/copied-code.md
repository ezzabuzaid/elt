# Code copied in this package

A browser that keeps a file of its own beside its Chromium profiles, as Arc keeps its sidebar and Dia its archive, answers how current that file is from two facts: whether the browser runs, and the later of the last write of the file and the last write of the browser. When the browser left no store of its profiles, or this process may not read them, the file alone gives the time.

Two places hold that rule, so it is copied, not extracted. The Rule of Three counts places: a third browser with a file of its own is the time to extract it. Until then, a fix of one copy is made in both, and the commit names both.

| Source                                                                         | Copy                                                        | What differs                                        |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------- | --------------------------------------------------- |
| source-arc-desktop `src/arc-desktop-source.ts`, `ArcDesktopSource.currentAsOf` | `src/dia-desktop-source.ts`, `DiaDesktopSource.currentAsOf` | The browser (`arc`, `dia`) and the SDK of the file. |
