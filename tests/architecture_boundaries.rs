//! Structural guard for the existing venue -> application dependency boundary.
use std::{fs, path::Path};
use syn::visit::Visit;

#[derive(Default)]
struct VenueDependencies {
    violations: Vec<String>,
    children: Vec<String>,
}

impl<'ast> Visit<'ast> for VenueDependencies {
    fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
        if module.attrs.iter().any(|attr| {
            attr.path().is_ident("cfg")
                && attr.parse_args::<syn::Path>().is_ok_and(|path| path.is_ident("test"))
        }) {
            return;
        }
        if module.content.is_none() {
            self.children.push(module.ident.to_string());
        }
        syn::visit::visit_item_mod(self, module);
    }

    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        if ident == "copytrading" || ident == "sqlx" {
            self.violations.push(ident.to_string());
        }
    }
}

fn inspect(source: &str) -> VenueDependencies {
    let parsed = syn::parse_file(source).expect("valid Rust source");
    let mut dependencies = VenueDependencies::default();
    dependencies.visit_file(&parsed);
    dependencies
}

fn inspect_modules(file: &Path, errors: &mut Vec<String>) {
    let source = fs::read_to_string(file).unwrap();
    let result = inspect(&source);
    if !result.violations.is_empty() {
        errors.push(format!("{}: {:?}", file.display(), result.violations));
    }
    let directory = if file.file_name().unwrap() == "mod.rs" {
        file.parent().unwrap().to_path_buf()
    } else {
        file.with_extension("")
    };
    for child in result.children {
        let flat = directory.join(format!("{child}.rs"));
        let nested = directory.join(child).join("mod.rs");
        inspect_modules(if flat.exists() { &flat } else { &nested }, errors);
    }
}

#[test]
fn venue_production_modules_do_not_depend_on_application_or_database() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut errors = Vec::new();
    inspect_modules(&root.join("src/venue/mod.rs"), &mut errors);
    assert!(errors.is_empty(), "venue boundary violations:\n{}", errors.join("\n"));
}

#[test]
fn boundary_check_detects_grouped_aliases_and_ignores_docs_and_test_modules() {
    let result = inspect(r#"
        //! crate::copytrading is described here, not imported.
        use crate::{copytrading::Thing as Alias, venue::Thing};
        fn database(_: &sqlx::SqlitePool) {}
        #[cfg(test)] mod tests { use crate::copytrading::TestFixture; }
        const TEXT: &str = "copytrading sqlx";
    "#);
    assert_eq!(result.violations, ["copytrading", "sqlx"]);
}
