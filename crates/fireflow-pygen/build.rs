//! Generate stub file for python interface.
//!
//! This is somewhat crude; however, the main thing we need to ensure is correct
//! is the return types since those aren't checked by stubtest. This is ensured
//! by the the proc macro crate that made these stubs; that process has a
//! stuctured pattern that is easy to automate. The only thing left to do here
//! is add the stub/identifier to the pyi file. If we screw this up, stubtest
//! will yell loudly because it is smart enough to check presence/absence of
//! names.

use fireflow_python as ff;
use fireflow_python::StubType;
use minijinja::{Environment, UndefinedBehavior, context, path_loader};
use serde::Serialize;

use std::env;
use std::error::Error;
use std::fs::File;
use std::io::BufWriter;
use std::path::{Path, PathBuf};

#[derive(Serialize)]
struct ClassAndMethodsStubs {
    name: &'static str,
    class_stub: &'static str,
    attr_stubs: Vec<&'static str>,
    prop_stubs: Vec<&'static str>,
    classmethod_stubs: Vec<&'static str>,
    method_stubs: Vec<&'static str>,
}

impl ClassAndMethodsStubs {
    fn new(name: &'static str, class_stub: &'static str) -> Self {
        Self {
            name,
            class_stub,
            attr_stubs: vec![],
            prop_stubs: vec![],
            classmethod_stubs: vec![],
            method_stubs: vec![],
        }
    }
}

enum ChildType {
    Attr,
    Prop,
    ClassMethod,
    Method,
}

fn render_stubs(tmpl_env: &Environment, outdir: &Path) -> Result<(), Box<dyn Error>> {
    let path = outdir.join("_pyreflow.pyi");
    let file = BufWriter::new(File::create(&path).unwrap());

    let tmpl = tmpl_env.get_template("_pyreflow.j2")?;

    let mut function_stubs = vec![];
    let mut class_stubs = vec![];
    let mut child_stubs = vec![];
    let mut function_names = vec![];
    let mut class_names = vec![];

    for s in ff::STUBS {
        match s.stubtype {
            StubType::Function(n) => {
                function_names.push(n);
                function_stubs.push(s.stub);
            }
            StubType::Class(n) => {
                let cn = n
                    .strip_prefix("Py")
                    .expect("class name should start with 'Py'");
                class_names.push(cn);
                class_stubs.push(ClassAndMethodsStubs::new(n, s.stub));
            }
            StubType::Classmethod(n) => child_stubs.push((n, s.stub, ChildType::ClassMethod)),
            StubType::Method(n) => child_stubs.push((n, s.stub, ChildType::Method)),
            StubType::Prop(n) => child_stubs.push((n, s.stub, ChildType::Prop)),
            StubType::Attr(n) => child_stubs.push((n, s.stub, ChildType::Attr)),
        }
    }

    for (n, s, t) in child_stubs {
        if let Some(c) = class_stubs.iter_mut().find(|c| c.name == n) {
            match t {
                ChildType::Attr => c.attr_stubs.push(s),
                ChildType::Prop => c.prop_stubs.push(s),
                ChildType::ClassMethod => c.classmethod_stubs.push(s),
                ChildType::Method => c.method_stubs.push(s),
            }
        } else {
            panic!("could not find parent {n}, proc macros were misconfigured")
        }
    }

    for c in &mut class_stubs {
        c.attr_stubs.sort_unstable();
        c.prop_stubs.sort_unstable();
        c.classmethod_stubs.sort_unstable();
        c.method_stubs.sort_unstable();
    }

    class_names.sort_unstable();
    function_names.sort_unstable();

    let context = context!(
        class_methods_stubs => class_stubs,
        function_stubs => function_stubs,
        function_names => function_names,
        class_names => class_names
    );

    let _ = tmpl.render_captured_to(context, file)?;

    Ok(())
}

fn render_pydantic(tmpl_env: &Environment, outdir: &Path) -> Result<(), Box<dyn Error>> {
    let path = outdir.join("pydantic.py");
    let file = BufWriter::new(File::create(&path).unwrap());

    let tmpl = tmpl_env.get_template("pydantic.j2")?;

    let context = context!(
        header_fields => ff::READ_HEADER_INNER_CONFIG_FIELDS,
        offset_fields => ff::READ_OFFSET_CONFIG_FIELDS,
        flat_fields => ff::READ_FLAT_TEXT_INNER_CONFIG_FIELDS,
        std_fields => ff::READ_STD_KEYWORDS_CONFIG_FIELDS,
        repair_fields => ff::READ_REPAIR_KEYWORDS_CONFIG_FIELDS,
        schema_fields => ff::READ_DATA_KEYWORDS_CONFIG_FIELDS,
        data_fields => ff::READ_DATASET_CONFIG_FIELDS,
        shared_fields => ff::READ_SHARED_CONFIG_FIELDS,
    );

    let _ = tmpl.render_captured_to(context, file)?;

    Ok(())
}

fn main() -> Result<(), Box<dyn Error>> {
    let manifest_dir = PathBuf::from(
        env::var_os("CARGO_MANIFEST_DIR")
            .expect("Cargo must set CARGO_MANIFEST_DIR for build scripts"),
    );

    let mut tmpl_env = Environment::new();
    tmpl_env.set_undefined_behavior(UndefinedBehavior::Strict);
    tmpl_env.set_loader(path_loader(manifest_dir.join("templates")));

    let outdir_var = env::var("OUT_DIR").expect("OUT_DIR should be defined in environment");
    let outdir = Path::new(&outdir_var);

    render_stubs(&tmpl_env, outdir)?;
    render_pydantic(&tmpl_env, outdir)?;

    Ok(())
}
