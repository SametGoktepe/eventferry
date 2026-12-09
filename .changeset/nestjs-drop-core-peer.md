---
"@eventferry/nestjs": patch
---

Drop the unused `@nestjs/core` peer dependency. The module only imports `@nestjs/common`; every Nest app already installs `@nestjs/core`, so nothing changes for users. This also republishes the package from CI with npm provenance.
