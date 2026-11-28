//! Structural guards for ledger ownership and production module dependencies.
use std::{fs, path::Path};
use syn::visit::Visit;

#[derive(Default)]
struct Dependencies {
    forbidden: &'static [&'static str],
    violations: Vec<String>,
    children: Vec<String>,
}

impl<'ast> Visit<'ast> for Dependencies {
    fn visit_item_mod(&mut self, module: &'ast syn::ItemMod) {
        if module.attrs.iter().any(|attr| {
            attr.path().is_ident("cfg")
                && attr
                    .parse_args::<syn::Path>()
                    .is_ok_and(|path| path.is_ident("test"))
        }) {
            return;
        }
        if module.content.is_none() {
            self.children.push(module.ident.to_string());
        }
        syn::visit::visit_item_mod(self, module);
    }

    fn visit_ident(&mut self, ident: &'ast syn::Ident) {
        if self.forbidden.iter().any(|name| ident == name) {
            self.violations.push(ident.to_string());
        }
    }
}

fn inspect(source: &str, forbidden: &'static [&'static str]) -> Dependencies {
    let parsed = syn::parse_file(source).expect("valid Rust source");
    let mut dependencies = Dependencies {
        forbidden,
        ..Default::default()
    };
    dependencies.visit_file(&parsed);
    dependencies
}

fn inspect_modules(file: &Path, forbidden: &'static [&'static str], errors: &mut Vec<String>) {
    let source = fs::read_to_string(file).unwrap();
    let result = inspect(&source, forbidden);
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
        inspect_modules(
            if flat.exists() { &flat } else { &nested },
            forbidden,
            errors,
        );
    }
}

#[test]
fn venue_production_modules_do_not_depend_on_application_or_database() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut errors = Vec::new();
    inspect_modules(
        &root.join("src/venue/mod.rs"),
        &["copytrading", "sqlx"],
        &mut errors,
    );
    assert!(
        errors.is_empty(),
        "venue boundary violations:\n{}",
        errors.join("\n")
    );
}

#[test]
fn ledger_evidence_and_eligibility_do_not_call_workers_or_order_orchestration() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/copytrading");
    let mut errors = Vec::new();
    for module in [
        "feedback.rs",
        "attempt_eligibility.rs",
        "book_observation.rs",
    ] {
        inspect_modules(
            &root.join(module),
            &["runner", "user_feedback", "orchestrate"],
            &mut errors,
        );
    }
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn boundary_check_detects_grouped_aliases_and_ignores_docs_and_test_modules() {
    let result = inspect(
        r#"
        //! crate::copytrading is described here, not imported.
        use crate::{copytrading::Thing as Alias, venue::Thing};
        fn database(_: &sqlx::SqlitePool) {}
        #[cfg(test)] mod tests { use crate::copytrading::TestFixture; }
        const TEXT: &str = "copytrading sqlx";
    "#,
        &["copytrading", "sqlx"],
    );
    assert_eq!(result.violations, ["copytrading", "sqlx"]);
}

/// Raw transaction statements bypass SQLx's rollback-on-drop bookkeeping.
/// Inspect query arguments so documentation and SQL trigger bodies remain valid.
#[derive(Default)]
struct RawTransactions(Vec<String>);

impl<'ast> Visit<'ast> for RawTransactions {
    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
        if let (syn::Expr::Path(function), Some(syn::Expr::Lit(argument))) =
            (call.func.as_ref(), call.args.first())
        {
            if let syn::Lit::Str(sql) = &argument.lit {
                let name = function.path.segments.last().unwrap().ident.to_string();
                let statement = sql.value();
                let verb = statement
                    .trim_start()
                    .split([' ', ';', '\n', '\t', '\r'])
                    .next();
                if matches!(
                    name.as_str(),
                    "query" | "raw_sql" | "query_scalar" | "query_as"
                ) && verb.is_some_and(|v| {
                    matches!(
                        v.to_ascii_uppercase().as_str(),
                        "BEGIN" | "COMMIT" | "ROLLBACK" | "END"
                    )
                }) {
                    self.0.push(statement);
                }
            }
        }
        syn::visit::visit_expr_call(self, call);
    }
}

#[test]
fn ledger_transactions_are_owned_by_sqlx() {
    let mut pending = vec![Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
    while let Some(path) = pending.pop() {
        if path.is_dir() {
            pending.extend(
                fs::read_dir(path)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            let mut raw = RawTransactions::default();
            raw.visit_file(&syn::parse_file(&fs::read_to_string(&path).unwrap()).unwrap());
            assert!(
                raw.0.is_empty(),
                "{} uses raw transaction SQL: {:?}",
                path.display(),
                raw.0
            );
        }
    }
}

#[test]
fn transaction_guard_distinguishes_owned_and_raw_begin() {
    let source = r#"fn sample() {
        pool.begin_with("BEGIN IMMEDIATE");
        sqlx::query(" begin immediate");
        sqlx::raw_sql("ROLLBACK;");
    }"#;
    let mut raw = RawTransactions::default();
    raw.visit_file(&syn::parse_file(source).unwrap());
    assert_eq!(raw.0, [" begin immediate", "ROLLBACK;"]);
}
