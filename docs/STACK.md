# Stack

## Used

| Tool | Why |
|---|---|
| .NET 10 (LTS) + C# 14 | `net10.0`, nullable reference types; the SDK version is pinned in `global.json`. |
| dotnet CLI + MSBuild | The standard build; one solution `Library.sln`. |
| xUnit + FsCheck | Example-based and property-based tests. |
| coverlet | Line coverage of the library. |
| NuGet lock files | `packages.lock.json` per project, restored in locked mode. |
| gitleaks | Secret scanning. |
| GitHub Actions + Dependabot | CI and weekly dependency updates. |

## Discarded

| Tool | Why not |
|---|---|
| StyleCop.Analyzers | `dotnet format` and `.editorconfig` cover layout without another package. |
| Central package management | One library and one test project; each project lists its own packages. |
| Shell scripts for gates | Not portable to Windows; the gates are a C# program in `scripts/Check/`. |
