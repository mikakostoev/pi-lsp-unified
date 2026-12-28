//! Built-in language server catalog.
//!
//! Based on pi-lsp-adapter's catalog (versions pinned there), extended with
//! the full language table from the unified spec. Adding a language means
//! adding one `ServerDef` entry here — the manager does not change.

#[derive(Debug, Clone, PartialEq)]
pub enum InstallerKind {
    Npm { packages: Vec<String> },
    Go { module: String },
    Github { repo: String, asset_template: String },
    /// Only check PATH; never downloads, never touches system binaries.
    System { hint: String },
}

#[derive(Debug, Clone)]
pub struct InstallSpec {
    pub kind: InstallerKind,
    pub version: String,
}

#[derive(Debug, Clone)]
pub struct ServerDef {
    pub id: &'static str,
    pub display_name: &'static str,
    /// Lower-cased extensions with leading dot.
    pub extensions: &'static [&'static str],
    pub language_by_ext: &'static [(&'static str, &'static str)],
    pub root_markers: &'static [&'static str],
    pub default_bin: &'static str,
    pub default_args: &'static [&'static str],
    pub install: InstallSpec,
    /// jdtls needs a per-workspace data dir and a launcher jar glob.
    pub needs_data_dir: bool,
}

fn npm(pkgs: &[&str], version: &str) -> InstallSpec {
    InstallSpec {
        kind: InstallerKind::Npm {
            packages: pkgs.iter().map(|s| s.to_string()).collect(),
        },
        version: version.to_string(),
    }
}
fn go(module: &str, version: &str) -> InstallSpec {
    InstallSpec {
        kind: InstallerKind::Go { module: module.to_string() },
        version: version.to_string(),
    }
}
fn github(repo: &str, asset_template: &str, version: &str) -> InstallSpec {
    InstallSpec {
        kind: InstallerKind::Github {
            repo: repo.to_string(),
            asset_template: asset_template.to_string(),
        },
        version: version.to_string(),
    }
}
#[allow(dead_code)]
fn system(hint: &str) -> InstallSpec {
    InstallSpec {
        kind: InstallerKind::System { hint: hint.to_string() },
        version: String::new(),
    }
}

pub fn builtin_catalog() -> Vec<ServerDef> {
    vec![
        ServerDef {
            id: "vtsls",
            display_name: "VTSLS / TypeScript",
            extensions: &[".ts", ".tsx", ".js", ".jsx", ".mjs", ".cjs", ".mts", ".cts"],
            language_by_ext: &[
                (".ts", "typescript"), (".tsx", "typescriptreact"),
                (".js", "javascript"), (".jsx", "javascriptreact"),
                (".mjs", "javascript"), (".cjs", "javascript"),
                (".mts", "typescript"), (".cts", "typescript"),
            ],
            root_markers: &["tsconfig.json", "jsconfig.json", "package.json", "pnpm-workspace.yaml", "bun.lockb", "yarn.lock", "package-lock.json", ".git"],
            default_bin: "vtsls",
            default_args: &["--stdio"],
            install: npm(&["@vtsls/language-server", "typescript"], "0.3.0"),
            needs_data_dir: false,
        },
        ServerDef {
            id: "pyright",
            display_name: "Pyright / Python",
            extensions: &[".py", ".pyi"],
            language_by_ext: &[(".py", "python"), (".pyi", "python")],
            root_markers: &["pyrightconfig.json", "pyproject.toml", "setup.py", "setup.cfg", "requirements.txt", "uv.lock", "poetry.lock", "Pipfile", ".git"],
            default_bin: "pyright-langserver",
            default_args: &["--stdio"],
            install: npm(&["pyright"], "1.1.410"),
            needs_data_dir: false,
        },
        ServerDef {
            id: "gopls",
            display_name: "gopls / Go",
            extensions: &[".go"],
            language_by_ext: &[(".go", "go")],
            root_markers: &["go.work", "go.mod", ".git"],
            default_bin: "gopls",
            default_args: &[],
            install: go("golang.org/x/tools/gopls", "v0.22.0"),
            needs_data_dir: false,
        },
        ServerDef {
            id: "rust-analyzer",
            display_name: "rust-analyzer / Rust",
            extensions: &[".rs"],
            language_by_ext: &[(".rs", "rust")],
            root_markers: &["Cargo.toml", "rust-project.json", "Cargo.lock", ".git"],
            default_bin: "rust-analyzer",
            default_args: &[],
            install: github("rust-lang/rust-analyzer", "rust-analyzer-{target}.gz", "2026-05-25"),
            needs_data_dir: false,
        },
        ServerDef {
            id: "clangd",
            display_name: "clangd / C / C++",
            extensions: &[".c", ".h", ".cpp", ".cc", ".cxx", ".hpp", ".hh", ".hxx", ".C"],
            language_by_ext: &[
                (".c", "c"), (".h", "c"), (".cpp", "cpp"), (".cc", "cpp"),
                (".cxx", "cpp"), (".hpp", "cpp"), (".hh", "cpp"), (".hxx", "cpp"), (".C", "cpp"),
            ],
            root_markers: &["compile_commands.json", "compile_flags.txt", "CMakeLists.txt", "meson.build", "Makefile", ".clangd", ".git"],
            default_bin: "clangd",
            default_args: &[],
            // Prefer system clangd (brew/apt); managed download is fallback only.
            install: github("clangd/clangd", "clangd-{clangd_target}-{version}.zip", "22.1.6"),
            needs_data_dir: false,
        },
        ServerDef {
            id: "jdtls",
            display_name: "Eclipse JDT LS / Java",
            extensions: &[".java"],
            language_by_ext: &[(".java", "java")],
            root_markers: &["pom.xml", "build.gradle", "build.gradle.kts", "settings.gradle", "settings.gradle.kts", ".project", ".git"],
            default_bin: "jdtls",
            default_args: &[],
            install: github("eclipse-jdtls/eclipse.jdt.ls", "eclipse-jdtls-{version}.tar.gz", "1.58.0"),
            needs_data_dir: true,
        },
        ServerDef {
            id: "jsonls",
            display_name: "JSON Language Server",
            extensions: &[".json", ".jsonc"],
            language_by_ext: &[(".json", "json"), (".jsonc", "jsonc")],
            root_markers: &["package.json", "tsconfig.json", ".git"],
            default_bin: "vscode-json-language-server",
            default_args: &["--stdio"],
            install: npm(&["vscode-langservers-extracted"], "4.10.0"),
            needs_data_dir: false,
        },
        ServerDef {
            id: "yamlls",
            display_name: "YAML Language Server",
            extensions: &[".yaml", ".yml"],
            language_by_ext: &[(".yaml", "yaml"), (".yml", "yaml")],
            root_markers: &[".yamlls.yaml", ".yamlls.yml", "docker-compose.yaml", "docker-compose.yml", ".git"],
            default_bin: "yaml-language-server",
            default_args: &["--stdio"],
            install: npm(&["yaml-language-server"], "1.23.0"),
            needs_data_dir: false,
        },
    ]
}

pub fn target_triple() -> String {
    let arch = match std::env::consts::ARCH {
        "aarch64" => "aarch64",
        "x86_64" => "x86_64",
        other => other,
    };
    let os = match std::env::consts::OS {
        "macos" => "apple-darwin",
        "linux" => "unknown-linux-gnu",
        "windows" => "pc-windows-msvc",
        other => other,
    };
    format!("{arch}-{os}")
}

pub fn clangd_target() -> String {
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "x86_64",
        other => other,
    };
    let os = match std::env::consts::OS {
        "macos" => "mac",
        "linux" => "linux",
        "windows" => "windows",
        other => other,
    };
    format!("{os}-{arch}")
}

pub fn platform_config_dirname() -> &'static str {
    match std::env::consts::OS {
        "macos" => "config_mac",
        "windows" => "config_win",
        _ => "config_linux",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn catalog_has_all_spec_servers() {
        let ids: Vec<&str> = builtin_catalog().iter().map(|s| s.id).collect();
        for want in ["vtsls", "pyright", "gopls", "rust-analyzer", "clangd", "jdtls", "jsonls", "yamlls"] {
            assert!(ids.contains(&want), "missing {want}");
        }
    }
    #[test]
    fn extensions_unique_main() {
        let c = builtin_catalog();
        let find = |ext: &str| c.iter().filter(|s| s.extensions.contains(&ext)).count();
        assert_eq!(find(".rs"), 1);
        assert_eq!(find(".py"), 1);
        assert_eq!(find(".go"), 1);
        assert_eq!(find(".ts"), 1);
    }
}
