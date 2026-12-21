extern crate proc_macro;

use fireflow_types::args::underscore as ta;
use fireflow_types::config::{self as tc, EnumStrIter as _};
use fireflow_types::keys::raw_std as sk;
use fireflow_types::row_buffer_size::RowBufferSize;
use fireflow_types::std_pattern::PATTERN_DELIMITER;
use fireflow_types::{keywords as tk, python as tp};

use nonempty::{IntoNonEmptyIterator as _, NEStr, NEVec, NonEmptyIterator as _};

use const_format::formatcp;
use derive_more::{AsRef, Display, From};
use derive_new::new;
use itertools::Itertools as _;
use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{ToTokens, format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::token::Comma;
use syn::{
    GenericArgument, Ident, LitInt, LitStr, Path, PathArguments, Type, parse_macro_input,
    parse_quote,
};

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::iter::{empty, once, repeat_n};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::string::ToString;

/// Italic RST format
macro_rules! italic {
    ($s:expr) => {
        formatcp!("*{}*", $s)
    };
}

fn italic(s: impl fmt::Display) -> String {
    format!("*{s}*")
}

/// Format for FCS keywords
macro_rules! fcs_kw {
    ($s:expr) => {
        italic!($s)
    };
}

fn fcs_kw(s: impl fmt::Display) -> String {
    italic(s)
}

/// Format for segments
macro_rules! fcs_seg {
    ($s:expr) => {
        italic!($s)
    };
}

/// Format for python code and FCS literals
macro_rules! code {
    ($s:expr) => {
        formatcp!("``{}``", $s)
    };
}

fn code(s: impl fmt::Display) -> String {
    format!("``{s}``")
}

/// Format for python arguments
macro_rules! arg {
    ($s:expr) => {
        code!($s)
    };
}

fn arg(s: impl fmt::Display) -> String {
    code(s)
}

/// Format for literal python strings (to avoid annoying quotes)
macro_rules! code_str {
    ($s:expr) => {
        code!(formatcp!("\"{}\"", $s))
    };
}

fn code_str(s: impl fmt::Display) -> String {
    code(format!("\"{s}\""))
}

#[proc_macro]
pub fn def_fcs_read_header(input: TokenStream) -> TokenStream {
    let fun_path = parse_macro_input!(input as Path);

    let conf_path = config_path("ReadHeaderConfig");

    let (header_conf, header_args, header_recs, _) = DocArgParam::new_read_header_config_params();
    let (offset_conf, offset_args, offset_recs, _) =
        DocArgParam::new_read_offset_config_params(None);

    let exc = PyException::new_pyreflow(PyreflowError::FileLayout)
        .desc(format!("if {HEADER} offsets are unparsable"));

    let doc = DocString::new_fun(format!("Read the {HEADER} of an FCS file."))
        .arg(DocArg::new_path_param(true))
        .args(header_args)
        .args(offset_args)
        .arg(DocArg::new_dataset_offset_param(true))
        .returns(DocReturn::new(PyClass::new_py(["api"], "Header")).exc([exc]));

    let stub = doc.impl_function_stub("fcs_read_header");

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    quote! {
        #stub

        #[pyfunction]
        #doc
        pub fn fcs_read_header(#fun_args) -> #ret_path {
            let header = #header_conf { #(#header_recs),* };
            let offset = #offset_conf { #(#offset_recs),* };
            let conf = #conf_path { header, offset };
            let header = #fun_path(&path, dataset_offset, &conf).py_resolve_commutative()?;
            Ok(header.into())
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_read_flat_text(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as ReadPaths2);
    let fun_one_path = &parsed.path0;
    let fun_many_path = &parsed.path1;

    let conf_path = config_path("ReadFlatTEXTConfig");

    let path_arg = DocArg::new_path_param(true);
    let (header_conf, header_args, header_recs, _) = DocArgParam::new_read_header_config_params();
    let (offset_conf, offset_args, offset_recs, _) =
        DocArgParam::new_read_offset_config_params(None);
    let (flat_conf, flat_args, flat_recs, _) = DocArgParam::new_read_flat_config_params();
    let (shared_conf, shared_args, shared_recs, _) = DocArgParam::new_shared_config_params();
    let dataset_offset_arg = DocArg::new_dataset_offset_param(true);

    let skip_arg = DocArg::new_skip_param("Number of datasets to skip");
    let limit_arg = DocArg::new_limit_param("Parse up to this many datasets");
    let scan_arg = DocArg::new_scan_param();
    let mmap_arg = DocArg::new_mmap_param();

    let conf_args: Vec<_> = header_args
        .into_iter()
        .chain(offset_args)
        .chain(flat_args)
        .chain(shared_args)
        .collect();

    let exc0 = PyException::new_pyreflow(PyreflowError::FileLayout)
        .desc(format!("If {HEADER} or {TEXT} are not parsable"));
    let xs = [exc0];

    let ret_pt = PyClass::new_py(["api"], "FlatTEXTOutput");

    let one_doc = DocString::new_fun(format!(
        "Read {HEADER} and {TEXT} from first dataset in FCS file."
    ))
    .arg(path_arg.clone())
    .args(conf_args.clone())
    .arg(dataset_offset_arg)
    .arg(mmap_arg.clone())
    .returns(DocReturn::new(ret_pt.clone()).exc(xs.clone()));

    let many_doc = DocString::new_fun(format!(
        "Read {HEADER} and {TEXT} from multiple datasets in FCS file."
    ))
    .arg(path_arg)
    .args(conf_args)
    .arg(skip_arg)
    .arg(limit_arg)
    .arg(scan_arg)
    .arg(mmap_arg)
    .returns(DocReturn::new(PyList::new1(ret_pt)).exc(xs));

    let one_fun_args = one_doc.fun_args();
    let one_ret_path = one_doc.ret_path();

    let many_fun_args = many_doc.fun_args();
    let many_ret_path = many_doc.ret_path();

    let conf_q = quote! {
        let header = #header_conf { #(#header_recs),* };
        let offset = #offset_conf { #(#offset_recs),* };
        let flat = #flat_conf { #(#flat_recs),* };
        let shared = #shared_conf { #(#shared_recs),* };
        let conf = #conf_path { header, flat, offset, shared };
    };

    let stub0 = one_doc.impl_function_stub("fcs_read_flat_text");
    let stub1 = many_doc.impl_function_stub("fcs_read_flat_texts");
    quote! {
        #stub0
        #stub1

        #[pyfunction]
        #one_doc
        pub fn fcs_read_flat_text(#one_fun_args) -> #one_ret_path {
            #conf_q
            Ok(#fun_one_path(&path, dataset_offset, mmap, &conf).py_resolve_commutative()?.into())
        }

        #[pyfunction]
        #many_doc
        pub fn fcs_read_flat_texts(#many_fun_args) -> #many_ret_path {
            #conf_q
            let xs = #fun_many_path(&path, skip, limit, scan, mmap, &conf).py_resolve_commutative()?;
            Ok(type_families::Functor::fmap(xs, Into::into))
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_read_std_text(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as ReadPaths2);
    let fun_one_path = &parsed.path0;
    let fun_many_path = &parsed.path1;

    let conf_path = config_path("ReadStdTEXTConfig");

    let path_arg = DocArg::new_path_param(true);
    let (header_conf, header_args, header_recs, _) = DocArgParam::new_read_header_config_params();
    let (offset_conf, offset_args, offset_recs, _) =
        DocArgParam::new_read_offset_config_params(None);
    let (flat_conf, flat_args, flat_recs, _) = DocArgParam::new_read_flat_config_params();
    let (std_conf, std_args, std_recs, _) = DocArgParam::new_read_std_config_params(None, false);
    let (repair_conf, repair_args, repair_recs, _) = DocArgParam::new_read_repair_config_params();
    let (layout_conf, layout_args, layout_recs, _) =
        DocArgParam::new_read_data_schema_config_params(None);
    let (shared_conf, shared_args, shared_recs, _) = DocArgParam::new_shared_config_params();
    let dataset_offset_arg = DocArg::new_dataset_offset_param(true);

    let conf_args = header_args
        .into_iter()
        .chain(offset_args)
        .chain(flat_args)
        .chain(std_args)
        .chain(repair_args)
        .chain(layout_args)
        .chain(shared_args);

    let skip_arg = DocArg::new_skip_param(format!(
        "Number of datasets to skip. The {HEADER} and {TEXT} from skipped \
         datasets will still be read to obtain {NEXTDATA} for the next \
         dataset in the file.",
    ));
    let limit_arg = DocArg::new_limit_param("Parse up to this many datasets");
    let scan_arg = DocArg::new_scan_param();
    let mmap_arg = DocArg::new_mmap_param();

    let exc0 = PyException::new_pyreflow(PyreflowError::FileLayout)
        .desc(format!("If {HEADER} or {TEXT} are unparsable"));
    let exc1 = PyException::new_extra();
    let exc2 = PyException::new_parse_keyval();
    let exc3 = PyException::new_pyreflow(PyreflowError::Relational)
        .desc("If keywords that are referenced by other keywords are missing");

    let xs = [exc0, exc1, exc2, exc3];

    let pt_ret =
        PyTuple::new1(PyUnion::new_anycoretext()).add(PyClass::new_py(["api"], "StdTEXTOutput"));

    let one_doc = DocString::new_fun(format!(
        "Read standardized {TEXT} from first dataset in FCS file."
    ))
    .arg(path_arg.clone())
    .args(conf_args.clone())
    .arg(dataset_offset_arg)
    .arg(mmap_arg.clone())
    .returns(DocReturn::new(pt_ret.clone()).exc(xs.clone()));

    let many_doc = DocString::new_fun(format!(
        "Read standardized {TEXT} from multiple datasets in FCS file."
    ))
    .arg(path_arg)
    .args(conf_args)
    .arg(skip_arg)
    .arg(limit_arg)
    .arg(scan_arg)
    .arg(mmap_arg)
    .returns(DocReturn::new(PyList::new1(pt_ret)).exc(xs));

    let one_fun_args = one_doc.fun_args();
    let one_ret_path = one_doc.ret_path();
    let many_fun_args = many_doc.fun_args();
    let many_ret_path = many_doc.ret_path();

    let conf_q = quote! {
        let header = #header_conf { #(#header_recs),* };
        let offset = #offset_conf { #(#offset_recs),* };
        let flat = #flat_conf {  #(#flat_recs),* };
        let standard = #std_conf { #(#std_recs),* };
        let repair = #repair_conf { #(#repair_recs),* };
        let layout = #layout_conf { #(#layout_recs),* };
        let shared = #shared_conf { #(#shared_recs),* };
        let conf = #conf_path { header, flat, offset, standard, repair, layout, shared };
    };

    let stub0 = one_doc.impl_function_stub("fcs_read_std_text");
    let stub1 = many_doc.impl_function_stub("fcs_read_std_texts");

    quote! {
        #stub0
        #stub1

        #[pyfunction]
        #one_doc
        pub fn fcs_read_std_text(#one_fun_args) -> #one_ret_path {
            #conf_q
            let (core, data) = #fun_one_path(&path, dataset_offset, mmap, &conf).py_resolve_commutative()?;
            Ok((core.into(), data.into()))
        }

        #[pyfunction]
        #many_doc
        pub fn fcs_read_std_texts(#many_fun_args) -> #many_ret_path {
            #conf_q
            let xs = #fun_many_path(&path, skip, limit, scan, mmap, &conf).py_resolve_commutative()?;
            Ok(type_families::Functor::fmap(xs, |(c, d)| (c.into(), d.into())))
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_read_flat_dataset(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as ReadPaths3);
    let fun_one_path = &parsed.path0;
    let fun_many_path = &parsed.path1;
    let fun_smry_path = &parsed.path2;

    let conf_path = config_path("ReadFlatDatasetConfig");

    let path_arg = DocArg::new_path_param(true);
    let (header_conf, header_args, header_recs, _) = DocArgParam::new_read_header_config_params();
    let (offset_conf, offset_args, offset_recs, _) =
        DocArgParam::new_read_offset_config_params(None);
    let (flat_conf, flat_args, flat_recs, _) = DocArgParam::new_read_flat_config_params();
    let (repair_conf, repair_args, repair_recs, _) = DocArgParam::new_read_repair_config_params();
    let (layout_conf, layout_args, layout_recs, _) =
        DocArgParam::new_read_data_schema_config_params(None);
    let (data_conf, data_args, data_recs, _) = DocArgParam::new_read_dataset_config_params(None);
    let (shared_conf, shared_args, shared_recs, _) = DocArgParam::new_shared_config_params();
    let dataset_offset_arg = DocArg::new_dataset_offset_param(true);

    let skip_arg = DocArg::new_skip_param(format!(
        "Number of datasets to skip. The {HEADER} and {TEXT} from skipped \
         datasets will still be read to obtain {NEXTDATA} for the next \
         dataset in the file.",
    ));
    let limit_arg = DocArg::new_limit_param("Parse up to this many datasets");
    let scan_arg = DocArg::new_scan_param();
    let mmap_arg = DocArg::new_mmap_param();

    let conf_args = header_args
        .into_iter()
        .chain(offset_args)
        .chain(flat_args)
        .chain(repair_args)
        .chain(layout_args)
        .chain(data_args)
        .chain(shared_args);

    let exc0 = PyException::new_pyreflow(PyreflowError::FileLayout)
        .desc(format!("If {HEADER}, {TEXT}, or {DATA} are unparsable"));
    // the only deprecated keyval that should be read here is $DATATYPE when its
    // value is A for 3.1+
    let exc1 = PyException::new_parse_keyval();
    let exc2 = PyException::new_pyreflow(PyreflowError::Relational).desc(format!(
        "If keywords are incompatible with indicated data schema for {DATA}"
    ));
    let exc3 = PyException::new_event_data();

    let xs = [exc0, exc1, exc2, exc3];

    let pt_data_ret = PyClass::new_py(["api"], "FlatDatasetOutput");
    let pt_smry_ret = PyClass::new_py(["api"], "DatasetSummary");

    let one_doc = DocString::new_fun("Read one dataset from FCS file in flat mode.")
        .arg(path_arg.clone())
        .args(conf_args.clone())
        .arg(dataset_offset_arg)
        .arg(scan_arg.clone())
        .arg(mmap_arg.clone())
        .returns(DocReturn::new(pt_data_ret.clone()).exc(xs.clone()));

    let many_doc = DocString::new_fun("Read multiple datasets from FCS file in flat mode.")
        .arg(path_arg.clone())
        .args(conf_args.clone())
        .arg(skip_arg.clone())
        .arg(limit_arg.clone())
        .arg(scan_arg.clone())
        .arg(mmap_arg.clone())
        .returns(DocReturn::new(PyList::new1(pt_data_ret)).exc(xs.clone()));

    let smry_doc = DocString::new_fun("Summarize datasets in FCS file.")
        .arg(path_arg)
        .args(conf_args)
        .arg(skip_arg)
        .arg(limit_arg)
        .arg(scan_arg)
        .arg(mmap_arg)
        .returns(DocReturn::new(PyList::new1(pt_smry_ret)).exc(xs));

    let one_fun_args = one_doc.fun_args();
    let one_ret_path = one_doc.ret_path();
    let many_fun_args = many_doc.fun_args();
    let many_ret_path = many_doc.ret_path();
    let smry_fun_args = smry_doc.fun_args();
    let smry_ret_path = smry_doc.ret_path();

    let conf_q = quote! {
        let header = #header_conf { #(#header_recs),* };
        let offset = #offset_conf { #(#offset_recs),* };
        let flat = #flat_conf { #(#flat_recs),* };
        let repair = #repair_conf { #(#repair_recs),* };
        let layout = #layout_conf { #(#layout_recs),* };
        let data = #data_conf { #(#data_recs),* };
        let shared = #shared_conf { #(#shared_recs),* };
        let conf = #conf_path { header, flat, offset, repair, layout, data, shared };
    };

    let stub0 = one_doc.impl_function_stub("fcs_read_flat_dataset");
    let stub1 = many_doc.impl_function_stub("fcs_read_flat_datasets");
    let stub2 = smry_doc.impl_function_stub("fcs_summarize");
    quote! {
        #stub0
        #stub1
        #stub2

        #[pyfunction]
        #one_doc
        pub fn fcs_read_flat_dataset(#one_fun_args) -> #one_ret_path {
            #conf_q
            Ok(#fun_one_path(&path, dataset_offset, scan, mmap, &conf).py_resolve_commutative()?.into())
        }

        #[pyfunction]
        #many_doc
        pub fn fcs_read_flat_datasets(#many_fun_args) -> #many_ret_path {
            #conf_q
            let xs = #fun_many_path(&path, skip, limit, scan, mmap, &conf).py_resolve_commutative()?;
            Ok(type_families::Functor::fmap(xs, Into::into))
        }

        #[pyfunction]
        #smry_doc
        pub fn fcs_summarize(#smry_fun_args) -> #smry_ret_path {
            #conf_q
            let xs = #fun_smry_path(&path, skip, limit, scan, mmap, &conf).py_resolve_commutative()?;
            Ok(type_families::Functor::fmap(xs, Into::into))
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_read_std_dataset(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as ReadPaths2);
    let fun_one_path = &parsed.path0;
    let fun_many_path = &parsed.path1;

    let conf_path = config_path("ReadStdDatasetConfig");

    let path_arg = DocArg::new_path_param(true);
    let (header_conf, header_args, header_recs, header_fields) =
        DocArgParam::new_read_header_config_params();
    let (offset_conf, offset_args, offset_recs, offset_fields) =
        DocArgParam::new_read_offset_config_params(None);
    let (flat_conf, flat_args, flat_recs, flat_fields) = DocArgParam::new_read_flat_config_params();
    let (std_conf, std_args, std_recs, std_fields) =
        DocArgParam::new_read_std_config_params(None, false);
    let (repair_conf, repair_args, repair_recs, repair_fields) =
        DocArgParam::new_read_repair_config_params();
    let (layout_conf, layout_args, layout_recs, layout_fields) =
        DocArgParam::new_read_data_schema_config_params(None);
    let (data_conf, data_args, data_recs, data_fields) =
        DocArgParam::new_read_dataset_config_params(None);
    let (shared_conf, shared_args, shared_recs, shared_fields) =
        DocArgParam::new_shared_config_params();
    let dataset_offset_arg = DocArg::new_dataset_offset_param(true);

    let conf_args = header_args
        .into_iter()
        .chain(offset_args)
        .chain(flat_args)
        .chain(std_args)
        .chain(repair_args)
        .chain(layout_args)
        .chain(data_args)
        .chain(shared_args);

    let skip_arg = DocArg::new_skip_param(format!(
        "Number of datasets to skip. The {HEADER} and {TEXT} from skipped \
         datasets will still be read to obtain {NEXTDATA} for the next \
         dataset in the file.",
    ));
    let limit_arg = DocArg::new_limit_param("Parse up to this many datasets");
    let scan_arg = DocArg::new_scan_param();
    let mmap_arg = DocArg::new_mmap_param();

    let exc0 = PyException::new_pyreflow(PyreflowError::FileLayout)
        .desc(format!("If {HEADER}, {TEXT}, or {DATA} are unparsable"));
    let exc1 = PyException::new_parse_keyval();
    let exc2 = PyException::new_pyreflow(PyreflowError::Relational).desc(format!(
        "If keywords are incompatible with indicated layout of {DATA} or \
         if keywords that are referenced by other keywords do not exist"
    ));
    let exc3 = PyException::new_event_data();
    let exc4 = PyException::new_extra();

    let xs = [exc0, exc1, exc2, exc3, exc4];

    let pt_ret = PyTuple::new1(PyUnion::new_anycoredataset())
        .add(PyClass::new_py(["api"], "StdDatasetOutput"));

    let one_doc = DocString::new_fun("Read one standardized dataset from FCS file.")
        .arg(path_arg.clone())
        .args(conf_args.clone())
        .arg(dataset_offset_arg)
        .arg(scan_arg.clone())
        .arg(mmap_arg.clone())
        .returns(DocReturn::new(pt_ret.clone()).exc(xs.clone()));

    let many_doc = DocString::new_fun("Read multiple standardized datasets from FCS file.")
        .arg(path_arg)
        .args(conf_args)
        .arg(skip_arg)
        .arg(limit_arg)
        .arg(scan_arg)
        .arg(mmap_arg)
        .returns(DocReturn::new(PyList::new1(pt_ret)).exc(xs));

    let one_fun_args = one_doc.fun_args();
    let one_ret_path = one_doc.ret_path();
    let many_fun_args = many_doc.fun_args();
    let many_ret_path = many_doc.ret_path();

    let conf_q = quote! {
        let header = #header_conf { #(#header_recs),* };
        let offset = #offset_conf { #(#offset_recs),* };
        let flat = #flat_conf { #(#flat_recs),* };
        let standard = #std_conf { #(#std_recs),* };
        let repair = #repair_conf { #(#repair_recs),* };
        let layout = #layout_conf { #(#layout_recs),* };
        let data = #data_conf { #(#data_recs),* };
        let shared = #shared_conf { #(#shared_recs),* };
        let conf = #conf_path { header, flat, offset, standard, repair, layout, data, shared };
    };

    let stub0 = one_doc.impl_function_stub("fcs_read_std_dataset");
    let stub1 = many_doc.impl_function_stub("fcs_read_std_datasets");

    quote! {
        // define all the config fields here since they are all required for
        // this function and therefore together in one place
        #header_fields
        #offset_fields
        #flat_fields
        #std_fields
        #repair_fields
        #layout_fields
        #data_fields
        #shared_fields

        #stub0
        #stub1

        #[pyfunction]
        #one_doc
        pub fn fcs_read_std_dataset(#one_fun_args) -> #one_ret_path {
            #conf_q
            let (core, data) = #fun_one_path(&path, dataset_offset, scan, mmap, &conf)
                .py_resolve_commutative()?;
            Ok((core.into(), data.into()))
        }

        #[pyfunction]
        #many_doc
        pub fn fcs_read_std_datasets(#many_fun_args) -> #many_ret_path {
            #conf_q
            let xs = #fun_many_path(&path, skip, limit, scan, mmap, &conf)
                .py_resolve_commutative()?;
            Ok(type_families::Functor::fmap(xs, |(c, d)| (c.into(), d.into())))
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_read_flat_dataset_with_keywords(input: TokenStream) -> TokenStream {
    let fun_path = parse_macro_input!(input as Path);

    let conf_path = config_path("ReadFlatDatasetFromKeywordsConfig");

    let path_arg = DocArg::new_path_param(true);
    let header_arg = DocArg::new_header_and_supp_param();
    let std_arg = DocArg::new_std_keywords_param();
    let scan_next_dataset_arg = DocArg::new_scan_param();
    let mmap_arg = DocArg::new_mmap_param();

    let (offset_conf, offset_args, offset_recs, _) =
        DocArgParam::new_read_offset_config_params(None);
    let (layout_conf, layout_args, layout_recs, _) =
        DocArgParam::new_read_data_schema_config_params(None);
    let (data_conf, data_args, data_recs, _) = DocArgParam::new_read_dataset_config_params(None);
    let (shared_conf, shared_args, shared_recs, _) = DocArgParam::new_shared_config_params();

    let exc0 = PyException::new_pyreflow(PyreflowError::FileLayout)
        .desc(format!("If {DATA} is unparsable"));
    // the only deprecated keyval that should be read here is $DATATYPE when its
    // value is A for 3.1+
    let exc1 = PyException::new_parse_keyval();
    let exc2 = PyException::new_pyreflow(PyreflowError::Relational).desc(format!(
        "If keywords are incompatible with indicated data schema for {DATA}"
    ));
    let exc3 = PyException::new_event_data();

    let xs = [exc0, exc1, exc2, exc3];

    let doc = DocString::new_fun("Read dataset from FCS file from keywords in flat mode.")
        .arg(path_arg)
        .arg(header_arg)
        .arg(std_arg)
        .args(offset_args)
        .args(layout_args)
        .args(data_args)
        .args(shared_args)
        .arg(scan_next_dataset_arg)
        .arg(mmap_arg)
        .returns(DocReturn::new(PyClass::new_py(["api"], "NewFlatDatasetFromKwsOutput")).exc(xs));

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_function_stub("fcs_read_flat_dataset_with_keywords");
    quote! {
        #stub

        #[pyfunction]
        #doc
        pub fn fcs_read_flat_dataset_with_keywords(#fun_args) -> #ret_path {
            let offset = #offset_conf { #(#offset_recs),* };
            let layout = #layout_conf { #(#layout_recs),* };
            let data = #data_conf { #(#data_recs),* };
            let shared = #shared_conf { #(#shared_recs),* };
            let conf = #conf_path { offset, layout, data, shared };
            let ret = #fun_path(
                &path,
                header.into(),
                &std,
                scan,
                mmap,
                &conf
            ).py_resolve_commutative()?;
            Ok(ret.into())
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_write_datasets(input: TokenStream) -> TokenStream {
    let fun_path = parse_macro_input!(input as Path);

    let path_arg = DocArg::new_path_param(false);
    let cores_arg = DocArg::new_param(
        "datasets",
        PyList::new1(PyUnion::new_anycoredataset()),
        "datasets to write",
    );

    let exc0 = PyException::new_segment_overflow(None);
    let exc1 = PyException::new_other_overflow();

    let xs = [exc0, exc1];

    let ret = DocReturn::new(PyOpt::new1(PyInt::new_nextdata()))
        .desc(format!(
            "the value of {NEXTDATA} as written in the last dataset if written"
        ))
        .exc(xs);

    let doc = DocString::new_fun("Write multiple datasets to path.")
        .para(format!(
            "The resulting file will include {HEADER}, {TEXT}, {DATA}, \
             {ANALYSIS}, and {OTHER} as present in this class."
        ))
        .arg(path_arg)
        .arg(cores_arg)
        .arg(DocArg::new_textdelim_param())
        .arg(DocArg::new_big_other_param())
        .arg(DocArg::new_compute_write_crc_param())
        .arg(DocArg::new_override_fil_param())
        .arg(DocArg::new_allow_non_std_time_name_param())
        .arg(DocArg::new_allow_over_bitmask())
        .arg(DocArg::new_disallow_over_range())
        .arg(DocArg::new_row_buffer_size_param(false))
        .returns(ret);

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_function_stub("fcs_write_datasets");
    quote! {
        #stub

        #[pyfunction]
        #doc
        pub fn fcs_write_datasets(#fun_args) -> #ret_path {
            let tconf = fireflow_types::config::WriteTEXTInnerConfig::new(
                delim,
                big_other.into(),
                compute_crc.into(),
                override_fil.into(),
                allow_non_std_time_name.into(),
            );
            let dconf = fireflow_types::config::WriteDatasetInnerConfig::new(
                tconf,
                allow_over_bitmask.into(),
                disallow_over_range.into(),
                row_buffer_size,
            );
            let cs = type_families::Functor::fmap(datasets, Into::into);
            #fun_path(&path, &cs[..], &dconf).py_resolve_commutative()
        }
    }
    .into()
}

#[proc_macro]
pub fn def_fcs_scan_dataset_boundaries(input: TokenStream) -> TokenStream {
    let fun_path = parse_macro_input!(input as Path);

    let path_arg = DocArg::new_path_param(false);
    let mmap_arg = DocArg::new_mmap_param();

    let ret = DocReturn::new(PyList::new1(
        PyTuple::new1(PyAlias::new_version()).add(PyInt::new_dataset_offset()),
    ))
    .desc("A list of pairs (version and offset) corresponding to each dataset in the file.");

    let doc = DocString::new_fun("Scan FCS file to find starting offset for each dataset.")
        .para(format!(
            "This is useful for situations where the {NEXTDATA} keyword cannot \
             be trusted and one suspects that there may be multiple datasets \
             in a file."
        ))
        .arg(path_arg)
        .arg(mmap_arg)
        .returns(ret);

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_function_stub("fcs_scan_dataset_boundaries");

    quote! {
        #stub

        #[pyfunction]
        #doc
        pub fn fcs_scan_dataset_boundaries(#fun_args) -> PyResult<#ret_path> {
            Ok(#fun_path(&path, mmap)?)
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_config_defaults(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();
    let name_str = name.to_string();
    let pyname = format_ident!("Py{name}");

    let strat: Path = parse_quote!(fireflow_types::config::ReadStrategy);
    let has_strat: Path = parse_quote!(fireflow_types::config::HasStrategy);

    let api_fun = |s| format!(":py:func:`~pyreflow.api.{s}`");

    let predoc = match name_str.as_str() {
        "ReadHeaderConfig" => {
            DocString::new_class(format!("Config for {}.", api_fun("fcs_read_header")))
        }
        "ReadFlatTEXTConfig" => DocString::new_class(format!("Config for reading flat {TEXT}."))
            .para(format!(
                "Can be used with {} and {}.",
                api_fun("fcs_read_flat_text"),
                api_fun("fcs_read_flat_texts")
            )),
        "ReadStdTEXTConfig" => {
            DocString::new_class(format!("Config for reading standardized {TEXT}.")).para(format!(
                "Can be used with {} and {}.",
                api_fun("fcs_read_std_text"),
                api_fun("fcs_read_std_texts")
            ))
        }
        "ReadFlatDatasetConfig" => DocString::new_class(format!(
            "Config for reading flat {TEXT} and {DATA}."
        ))
        .para(format!(
            "Can be used with {} and {}.",
            api_fun("fcs_read_flat_dataset"),
            api_fun("fcs_read_flat_datasets")
        )),
        "ReadStdDatasetConfig" => DocString::new_class(format!(
            "Config for reading flat {TEXT} and {DATA}."
        ))
        .para(format!(
            "Can be used with {} and {}.",
            api_fun("fcs_read_std_dataset"),
            api_fun("fcs_read_std_datasets")
        )),
        "ReadFlatDatasetFromKeywordsConfig" => DocString::new_class(format!(
            "Config for {}.",
            api_fun("fcs_read_flat_dataset_with_keywords")
        )),
        s => panic!("unsupported type '{s}'"),
    };

    let doc = predoc.doc();

    let q = quote! {
        #doc
        #[pyclass(name = #name_str)]
        pub struct #pyname;

        #[pymethods]
        impl #pyname {
            /// Return standards-compliant configuration.
            ///
            /// :rtype: :py:class:`dict`\ [:py:class:`str`, :obj:`~typing.Any`]
            #[classmethod]
            fn strict(_: &Bound<'_, pyo3::types::PyType>) -> #path {
                #has_strat::new_with_strategy(#strat::Strict)
            }

            /// Return non-compliant configuration optimized to preserve data.
            ///
            /// All non-trivial metadata (ie whitespace, blank keys, etc) will be
            /// preserved.
            ///
            /// :rtype: :py:class:`dict`\ [:py:class:`str`, :obj:`~typing.Any`]
            #[classmethod]
            fn scalpel(_: &Bound<'_, pyo3::types::PyType>) -> #path {
                #has_strat::new_with_strategy(#strat::Scalpel)
            }

            /// Return non-compliant configuration optimized to read data.
            ///
            /// Metadata may be destroyed or dropped.
            ///
            /// :rtype: :py:class:`dict`\ [:py:class:`str`, :obj:`~typing.Any`]
            #[classmethod]
            fn sledgehammer(_: &Bound<'_, pyo3::types::PyType>) -> #path {
                #has_strat::new_with_strategy(#strat::Sledgehammer)
            }
        }
    };
    q.into()
}

#[proc_macro]
pub fn impl_config_defaults_newcore(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();
    let name_str = name.to_string();
    let pyname = format_ident!("Py{name}");

    let strat: Path = parse_quote!(fireflow_types::config::ReadStrategy);
    let version: Path = parse_quote!(fireflow_types::keywords::Version);
    let res: Path = parse_quote!(PyResult<Bound<'py, PyDict>>);

    let predoc = match name_str.as_str() {
        "NewCoreTEXTConfig" => DocString::new_class("Config for ``CoreTEXT*.from_kws()``."),
        "NewCoreDatasetConfig" => DocString::new_class("Config for ``CoreDataset*.from_kws()``."),
        s => panic!("unsupported type '{s}'"),
    };

    let doc = predoc.doc();

    let q = quote! {
        #doc
        #[pyclass(name = #name_str)]
        pub struct #pyname;

        #[pymethods]
        impl #pyname {
            /// Return standards-compliant configuration.
            ///
            /// :rtype: :py:class:`dict`\ [:py:class:`str`, :obj:`~typing.Any`]
            #[classmethod]
            fn strict<'py>(
                _: &Bound<'_, PyType>,
                version: #version,
                py: Python<'py>,
            ) -> #res {
                #path::dump_model_version(version, #strat::Strict, py)
            }

            /// Return non-compliant configuration optimized to preserve data.
            ///
            /// All non-trivial metadata (ie whitespace, blank keys, etc) will be
            /// preserved.
            ///
            /// :rtype: :py:class:`dict`\ [:py:class:`str`, :obj:`~typing.Any`]
            #[classmethod]
            fn scalpel<'py>(
                _: &Bound<'_, PyType>,
                version: #version,
                py: Python<'py>,
            ) -> #res {
                #path::dump_model_version(version, #strat::Scalpel, py)
            }

            /// Return non-compliant configuration optimized to read data.
            ///
            /// Metadata may be destroyed or dropped.
            ///
            /// :rtype: :py:class:`dict`\ [:py:class:`str`, :obj:`~typing.Any`]
            #[classmethod]
            fn sledgehammer<'py>(
                _: &Bound<'_, PyType>,
                version: #version,
                py: Python<'py>,
            ) -> #res {
                #path::dump_model_version(version, #strat::Sledgehammer, py)
            }
        }
    };
    q.into()
}

#[proc_macro]
pub fn impl_py_header(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let dataset_offset =
        DocArg::new_dataset_offset_param(false).into_ro(|_, _| quote!(self.0.dataset_offset));

    let version = DocArgROIvar::new_version_ivar();

    let final_offsets = DocArgROIvar::new_ivar_ro(
        "final_offsets",
        PyClass::new_py(["api"], "FinalHeaderOffsets"),
        format!("The offsets from {HEADER} after corrections were applied."),
        |_, _| quote!(self.0.final_offsets.clone().into()),
    );

    let original_offsets = DocArgROIvar::new_ivar_ro(
        "original_offsets",
        PyClass::new_py(["api"], "OriginalHeaderOffsets"),
        format!("The original offset pairs from {HEADER} as written in the file."),
        |_, _| quote!(self.0.original_offsets.clone().into()),
    );

    let overlaps = DocArgROIvar::new_ivar_ro(
        "overlaps",
        PyList::new1(PyClass::new_py(["api"], "HeaderToHeaderOffsetsOverlap")),
        format!("Overlaps between {HEADER} offset pairs."),
        |_, _| quote!(self.0.overlaps.iter().cloned().map(Into::into).collect()),
    );

    let dark = DocArgROIvar::new_ivar_ro(
        "dark_bytes",
        PyOpt::new1(PyAlias::new_dark_bytes()),
        format!("Bytes between the end of the {HEADER} and the first segment."),
        |_, _| quote!(self.0.dark_bytes.clone()),
    );

    let ns = DocArgROIvar::new_ivar_ro(
        "read_header_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent reading {HEADER}"),
        |_, _| quote!(self.0.read_header_ns),
    );

    let args = [
        dataset_offset,
        version,
        final_offsets,
        original_offsets,
        overlaps,
        dark,
        ns,
    ];

    let doc = DocString::new_class(format!("The {HEADER} segment from an FCS dataset.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    dataset_offset,
                    version.into(),
                    final_offsets.into(),
                    original_offsets.into(),
                    overlaps.into_iter().map(Into::into).collect(),
                    dark_bytes,
                    read_header_ns,
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("dataset_offset", self.dataset_offset())?;
            //     ret.set_item("version", self.version())?;
            //     ret.set_item("final_offsets", self.final_offsets().dict(py)?)?;
            //     ret.set_item("original_offsets", self.original_offsets().dict(py)?)?;
            //     ret.set_item("overlaps", self.overlaps())?;
            //     ret.set_item("dark_bytes", self.dark_bytes())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_valid_keywords(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let std = DocArg::new_std_keywords_param().into_ro(|_, _| quote!(self.0.std.clone().into()));
    let pnonstd = DocArg::new_pnonstd_keywords_param("pnonstd")
        .into_ro(|_, _| quote!(self.0.pnonstd.clone().into()));
    let pstd =
        DocArg::new_pstd_keywords_param("pstd").into_ro(|_, _| quote!(self.0.pstd.clone().into()));
    let nonstd =
        DocArg::new_nonstd_keywords_param().into_ro(|_, _| quote!(self.0.nonstd.clone().into()));

    let args = [std, pnonstd, pstd, nonstd];

    let doc = DocString::new_class("Standard and non-standard keywords.").args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(std, pnonstd, pstd, nonstd).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("std", self.std())?;
            //     ret.set_item("nonstd", self.nonstd())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_header_offsets(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let bare_path = path_strip_args(path.clone());
    let name = path.segments.last().unwrap().ident.clone();

    let text = DocArg::new_text_offsets_param().into_ro(|_, _| quote!(self.0.text()));
    let data = DocArg::new_data_offsets_param("data", SegmentSrc::Header)
        .into_ro(|_, _| quote!(self.0.data()));
    let analysis = DocArg::new_analysis_offsets_param("analysis", SegmentSrc::Header, false)
        .into_ro(|_, _| quote!(self.0.analysis()));

    let other = DocArg::new_other_offset_pairs_param().into_ro(|_, _| quote!(self.0.py_other()));

    let args = [text, data, analysis, other];

    let doc = DocString::new_class(format!("The offsets from {HEADER}.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                let x = #bare_path::try_new(
                    text,
                    data,
                    analysis,
                    others,
                )?;
                Ok(x.0.into())
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("text", self.text())?;
            //     ret.set_item("data", self.data())?;
            //     ret.set_item("analysis", self.analysis())?;
            //     ret.set_item("others", self.others())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_original_header_offsets(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let bare_path = path_strip_args(path.clone());
    let name = path.segments.last().unwrap().ident.clone();

    let text = DocArg::new_uncorrected_header_offsets_param("text", AnySegment::PrimaryTEXT)
        .into_ro(|_, _| quote!(self.0.text));
    let data = DocArg::new_uncorrected_header_offsets_param("data", AnySegment::Data)
        .into_ro(|_, _| quote!(self.0.data));
    let analysis = DocArg::new_uncorrected_header_offsets_param("analysis", AnySegment::Analysis)
        .into_ro(|_, _| quote!(self.0.analysis));

    let other = DocArg::new_param(
        "others",
        PyList::new1(PyAlias::new_original_offsets()),
        format!("The uncorrected {OTHER} segments from {HEADER}."),
    )
    .into_ro(|_, _| quote!(self.0.other.clone()));

    let args = [text, data, analysis, other];

    let doc = DocString::new_class(format!("The uncorrected segments from {HEADER}")).args(args);
    let inner_args = doc.idents();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("text", self.text())?;
            //     ret.set_item("data", self.data())?;
            //     ret.set_item("analysis", self.analysis())?;
            //     ret.set_item("others", self.others())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_flat_text_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let kws = DocArg::new_valid_keywords_param("keywords")
        .into_ro(|_, _| quote!(self.0.keywords.clone().into()));

    let flat = DocArg::new_flat_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.flat_diagnostics.clone().into()));

    let args = [kws, flat];

    let doc = DocString::new_class(format!("Parsed {HEADER} and {TEXT}.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(keywords.into(), flat_diagnostics.into()).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("kws", self.kws().dict(py)?)?;
            //     ret.set_item("flat_diagnostics", self.flat_diagnostics().dict(py)?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_flat_dataset_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let kws = DocArg::new_valid_keywords_param("keywords")
        .into_ro(|_, _| quote!(self.0.keywords.clone().into()));

    let flat_diagnostics = DocArg::new_ivar_ro(
        "flat_diagnostics",
        PyClass::new_py(["api"], "FlatTEXTDiagnostics"),
        format!("Diagnostics from parsing {TEXT} segment."),
        |n, _| quote!(self.0.#n.clone().into()),
    );

    let dataset = DocArgROIvar::new_dataset_ivar(false);

    let scores = DocArg::new_version_scores_param();

    let repair = DocArg::new_repair_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.repair_diagnostics.clone().into()));

    let args = [kws, flat_diagnostics, dataset, scores, repair];

    let doc = DocString::new_class("Dataset from FCS file parsed with flat mode.").args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    keywords.into(),
                    flat_diagnostics.into(),
                    dataset.into(),
                    version_scores.map(|(a, b, c, d)| (a.into(), b.into(), c.into(), d.into())),
                    repair_diagnostics.into(),
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     let vs = self
            //         .version_scores()
            //         .map(|(v20, v30, v31, v32)| {
            //              (v20.dict(), v30.dict(), v31.dict(), v32.dict())
            //         });
            //     ret.set_item("text", self.text().dict(py)?)?;
            //     ret.set_item("dataset", self.dataset().dict(py)?)?;
            //     ret.set_item("version_scores", vs)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_flat_dataset_with_kws_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let data = DocArg::new_data_param(false).into_ro(|_, _| quote!(self.0.data.clone().into()));
    let analysis =
        DocArg::new_analysis_param(false).into_ro(|_, _| quote!(self.0.analysis.clone()));
    let others = DocArg::new_others_param(false).into_ro(|_, _| quote!(self.0.others.clone()));
    let dataset_offsets = DocArg::new_dataset_offsets_param()
        .into_ro(|_, _| quote!(self.0.dataset_offsets.clone().into()));
    let schema = DocArg::new_data_schema_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.schema_diagnostics.clone().into()));
    let dataset = DocArg::new_dataset_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.dataset_diagnostics.clone().into()));

    let args = [data, analysis, others, dataset_offsets, schema, dataset];
    let doc = DocString::new_class(format!("Dataset from parsing flat {TEXT}.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    data.into(),
                    analysis,
                    others,
                    dataset_offsets.into(),
                    schema_diagnostics.into(),
                    dataset_diagnostics.into(),
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("data", self.data())?;
            //     ret.set_item("analysis", self.analysis())?;
            //     ret.set_item("others", self.others())?;
            //     ret.set_item("dataset_offsets", self.dataset_offsets().dict(py)?)?;
            //     ret.set_item("schema_diagnostics", self.schema_diagnostics().dict(py)?)?;
            //     ret.set_item("dataset_diagnostics", self.dataset_diagnostics().dict(py)?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_new_flat_dataset_with_kws_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let dataset = DocArgROIvar::new_dataset_ivar(false);

    let header = DocArgROIvar::new_ivar_ro(
        "header",
        PyClass::new_py(["api"], "FinalHeaderOffsets"),
        format!("(Possibly modified) offsets used to parse {HEADER}."),
        |_, _| quote!(self.0.header.clone().into()),
    );

    let args = [dataset, header];
    let doc = DocString::new_class(format!(
        "Output of using keywords to crate new standardized {TEXT} and {DATA}."
    ))
    .args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(dataset.into(), header.into()).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("dataset", self.dataset().dict(py)?)?;
            //     ret.set_item("header", self.header().dict(py)?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_supp_text_offsets_origin(input: TokenStream) -> TokenStream {
    const ORIGIN_TYPE: &str = "origin_type";
    const FINAL_OFFSETS: &str = "final_offsets";
    const ORIGINAL_OFFSETS: &str = "original_offsets";
    const OTHER_INDEX: &str = "other_index";
    const OVERLAPS: &str = "overlaps";
    const OVERFLOW: &str = "overflow";
    const HALF_OFFSETS: &str = "half_offsets";

    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let origin_type_rstype = parse_quote!(fireflow_types::python::SuppTEXTOffsetOriginType);
    let origin_type_pt =
        PyAlias::new_py(["typing"], "SuppTEXTOffsetsOriginType").rstype(origin_type_rstype);

    let origin_type = DocArg::new_param(
        ORIGIN_TYPE,
        origin_type_pt,
        format!(
            "The discrete configuration of the supplemental {TEXT} \
             offsets that produced this configuration."
        ),
    )
    .into_ro(|_, _| quote!(self.0.py_origin_type()));

    let original_offsets = DocArg::new_param(
        ORIGINAL_OFFSETS,
        PyOpt::new1(PyAlias::new_original_offsets()),
        format!("The original supplemental {TEXT} offsets as written in the file."),
    )
    .into_ro(|_, _| quote!(self.0.py_original_offsets()));

    let final_offsets = DocArg::new_param(
        FINAL_OFFSETS,
        PyOpt::new1(PyAlias::new_supp_text_offsets()),
        format!("The final offsets used to read supplemental {TEXT}."),
    )
    .into_ro(|_, _| quote!(self.0.py_final_offsets()));

    let other_index = DocArg::new_param(
        OTHER_INDEX,
        PyOpt::new1(RsInt::Usize),
        format!(
            "The index of the {OTHER} offsets which duplicate supplemental \
             {TEXT} if applicable."
        ),
    )
    .into_ro(|_, _| quote!(self.0.py_other_index()));

    let overlaps = DocArg::new_param(
        OVERLAPS,
        PyList::new1(PyClass::new_py(["api"], "SuppToHeaderOffsetsOverlap")),
        format!("Overlaps between supplemental {TEXT} and {HEADER} offsets."),
    )
    .into_ro(|_, _| {
        quote!(
            self.0
                .py_overlaps()
                .iter()
                .cloned()
                .map(Into::into)
                .collect()
        )
    });

    let overflow = DocArg::new_param(
        OVERFLOW,
        PyOpt::new1(PyClass::new_py(["api"], "SuppOffsetsOverflow")),
        format!("Amount by which supp {TEXT} exceeded {NEXTDATA} or end of file."),
    )
    .into_ro(|_, _| quote!(self.0.py_overflow().map(Into::into)));

    let half_offsets = DocArg::new_param(
        HALF_OFFSETS,
        PyOpt::new1(PyTuple::new1(RsInt::I128).add(PyBool::default())),
        format!(
            "A single supp {TEXT} offset if only one was present. \
             Second element will be {TRUE} if the offset was the beginning offset."
        ),
    )
    .into_ro(|_, _| quote!(self.0.py_half_offsets()));

    let args = [
        origin_type,
        final_offsets,
        original_offsets,
        other_index,
        overlaps,
        overflow,
        half_offsets,
    ];

    let doc = DocString::new_class(format!(
        "Output from reading supplemental {TEXT} offsets from file."
    ))
    .args(args)
    .para(format!(
        "The meaning of each configuration and possible values for other \
         attributes is determined by {}:",
        arg(ORIGIN_TYPE)
    ))
    .para(format!(
        "* {}: offsets are empty. Nothing was done. All other attributes are null. \
         2.0 files will always return this since they do not have supplemental \
         {TEXT} at all.",
        code_str(tp::SUPP_OFFSET_ORIGIN_EMPTY_LEVEL)
    ))
    .para(format!(
        "* {}: offsets were required based on version but could not be parsed, \
         either because they were missing entirely or the keywords were not \
         valid numbers. All other attributes are null.",
        code_str(tp::SUPP_OFFSET_ORIGIN_UNPARSED_LEVEL)
    ))
    .para(format!(
        "* {}: offsets were optional based on version and only one was parsed. \
         The single offset will be encoded in {HALF_OFFSETS}. \
         All other attributes are null.",
        code_str(tp::SUPP_OFFSET_ORIGIN_HALF_PARSED_LEVEL)
    ))
    .para(format!(
        "* {}: offsets were required based on version, were parsed to digits, \
         but did not form valid offsets. {} will have the original offsets.",
        code_str(tp::SUPP_OFFSET_ORIGIN_MALFORMED_LEVEL),
        arg(ORIGINAL_OFFSETS)
    ))
    .para(format!(
        "* {}: offsets were parsed and were exact duplicates of primary {TEXT} \
         and were thus ignored. All other attributes are null since this \
         situation adds no more new information.",
        code_str(tp::SUPP_OFFSET_ORIGIN_DUP_PTEXT_LEVEL),
    ))
    .para(format!(
        "* {}: offsets were parsed and were exact duplicates of {ANALYSIS} \
         and were thus ignored. All other attributes are null since this \
         situation adds no more new information.",
        code_str(tp::SUPP_OFFSET_ORIGIN_DUP_ANALYSIS_LEVEL),
    ))
    .para(format!(
        "* {}: offsets were parsed but ignored by user request. If keywords \
         were valid and parsed to digits, they will be returned via {}.",
        code_str(tp::SUPP_OFFSET_ORIGIN_IGNORED_LEVEL),
        arg(ORIGINAL_OFFSETS)
    ))
    .para(format!(
        "* {}: offsets were parsed and were exact duplicates of an {OTHER} \
         segment. In this case, the segment was assumed to be a real \
         supplemental {TEXT} segment and thus was read while the {OTHER} offsets \
         were ignored. The index of the matching {OTHER} offsets is recorded in \
         {index}. The final and original offsets are returned in {final} and \
         {orig}. Overlaps are recorded in {oo} and {no} if applicable.",
        code_str(tp::SUPP_OFFSET_ORIGIN_DUP_OTHER_LEVEL),
        index = arg(OTHER_INDEX),
        final = arg(FINAL_OFFSETS),
        orig = arg(ORIGINAL_OFFSETS),
        oo = arg(OVERLAPS),
        no = arg(OVERFLOW),
    ))
    .para(format!(
        "* {}: offsets were parsed and valid; they did not overlap anything else. \
         {index} will be null. The final and original offsets are returned in \
         {final} and {orig}. Overlaps are recorded in {oo} and {no} if applicable.",
        code_str(tp::SUPP_OFFSET_ORIGIN_VALID_LEVEL),
        index = arg(OTHER_INDEX),
        final = arg(FINAL_OFFSETS),
        orig = arg(ORIGINAL_OFFSETS),
        oo = arg(OVERLAPS),
        no = arg(OVERFLOW),
    ));

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                let ret = #path::py_try_new(
                    origin_type,
                    final_offsets,
                    original_offsets,
                    other_index,
                    overlaps.into_iter().map(Into::into).collect(),
                    overflow.map(Into::into),
                    half_offsets
                )?;
                Ok(ret.into())
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("origin_type", self.origin_type())?;
            //     ret.set_item("final_offsets", self.final_offsets())?;
            //     ret.set_item("original_offsets", self.original_offsets())?;
            //     ret.set_item("other_index", self.other_index())?;
            //     ret.set_item("overlaps", self.overlaps())?;
            //     ret.set_item("overflow", self.overflow())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_text_offsets_origin(input: TokenStream) -> TokenStream {
    const ORIGIN_TYPE: &str = "origin_type";
    const ORIGINAL_OFFSETS: &str = "original_offsets";
    const OVERLAPS: &str = "overlaps";
    const OVERFLOW: &str = "overflow";
    const HALF_OFFSETS: &str = "half_offsets";

    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let origin_type_rstype = parse_quote!(fireflow_types::python::TEXTOffsetOriginType);
    let origin_type_pt =
        PyAlias::new_py(["typing"], "TEXTOffsetsOriginType").rstype(origin_type_rstype);

    let origin_type = DocArg::new_param(
        ORIGIN_TYPE,
        origin_type_pt,
        "The discrete configuration of these \
         offsets that produced this configuration.",
    )
    .into_ro(|_, _| quote!(self.0.py_origin_type()));

    let original_offsets = DocArg::new_param(
        ORIGINAL_OFFSETS,
        PyOpt::new1(PyAlias::new_original_offsets()),
        "The original offsets as written in the file.",
    )
    .into_ro(|_, _| quote!(self.0.py_original_offsets()));

    let overlaps = DocArg::new_param(
        OVERLAPS,
        PyList::new1(PyClass::new_py(["api"], "TextToHeaderOrSuppOffsetsOverlap")),
        format!("Overlaps between these offsets {TEXT} and {HEADER}/supp {TEXT} offsets."),
    )
    .into_ro(|_, _| {
        quote!(
            self.0
                .py_overlaps()
                .iter()
                .cloned()
                .map(Into::into)
                .collect()
        )
    });

    let overflow = DocArg::new_param(
        OVERFLOW,
        PyOpt::new1(PyClass::new_py(["api"], "TextOffsetsOverflow")),
        format!("Amount by which this offset exceeded {NEXTDATA} or end of file."),
    )
    .into_ro(|_, _| quote!(self.0.py_overflow().map(Into::into)));

    let half_offsets = DocArg::new_param(
        HALF_OFFSETS,
        PyOpt::new1(PyTuple::new1(RsInt::I128).add(PyBool::default())),
        format!(
            "A single supp {TEXT} offset if only one was present. \
             Second element will be {TRUE} if the offset was the beginning offset."
        ),
    )
    .into_ro(|_, _| quote!(self.0.py_half_offsets()));

    let args = [
        origin_type,
        original_offsets,
        overlaps,
        overflow,
        half_offsets,
    ];
    let doc = DocString::new_class(format!(
        "Output from reading {DATA} or {ANALYSIS} offsets from {TEXT} in file."
    ))
    .args(args)
    .para(format!(
        "The meaning of each configuration and possible values for other \
         attributes is determined by {}:",
        arg(ORIGIN_TYPE)
    ))
    .para(format!(
        "* {}: offsets are empty and those from {HEADER} were used. \
         All other attributes are null. 2.0 files will always return this since \
         they do not have {TEXT} offset keywords at all.",
        code_str(tp::TEXT_OFFSET_ORIGIN_EMPTY_TEXT_LEVEL)
    ))
    .para(format!(
        "* {}: offsets were parsed but ignored by user request. If keywords \
         were valid and parsed to digits, they will be returned via {}.",
        code_str(tp::TEXT_OFFSET_ORIGIN_IGNORED_LEVEL),
        arg(ORIGINAL_OFFSETS)
    ))
    .para(format!(
        "* {}: offsets were required based on version but could not be parsed, \
         either because they were missing entirely or the keywords were not \
         valid numbers. All other attributes are null.",
        code_str(tp::TEXT_OFFSET_ORIGIN_UNPARSED_LEVEL)
    ))
    .para(format!(
        "* {}: offsets were optional based on version and only one was parsed. \
         The single offset will be encoded in {HALF_OFFSETS}. \
         All other attributes are null.",
        code_str(tp::TEXT_OFFSET_ORIGIN_HALF_PARSED_LEVEL)
    ))
    .para(format!(
        "* {}: offsets were required based on version, were parsed to digits, \
         but did not form valid offsets. {} will have the original offsets.",
        code_str(tp::TEXT_OFFSET_ORIGIN_MALFORMED_LEVEL),
        arg(ORIGINAL_OFFSETS)
    ))
    .para(format!(
        "* {}: offsets exactly match those in {HEADER}. All attributes are null \
         since this situation provides no new information.",
        code_str(tp::TEXT_OFFSET_ORIGIN_MATCH_LEVEL),
    ))
    .para(format!(
        "* {}: offsets mismatch those in {HEADER} and {HEADER} was chosen via \
         user config. {} will have the original offsets.",
        code_str(tp::TEXT_OFFSET_ORIGIN_MISMATCH_HEADER_LEVEL),
        arg(ORIGINAL_OFFSETS)
    ))
    .para(format!(
        "* {}: offsets mismatch those in {HEADER} and {TEXT} was chosen via \
         user config. The original offsets are returned in {orig}. \
         Overlaps are recorded in {oo} and {no} if applicable.",
        code_str(tp::TEXT_OFFSET_ORIGIN_MISMATCH_TEXT_LEVEL),
        orig = arg(ORIGINAL_OFFSETS),
        oo = arg(OVERLAPS),
        no = arg(OVERFLOW)
    ))
    .para(format!(
        "* {}: {HEADER} offsets were empty and {TEXT} were parsed and found to \
         be valid. {orig} will have the original offsets. Overlaps are \
         recorded in {oo} and {no} if applicable.",
        code_str(tp::TEXT_OFFSET_ORIGIN_EMPTY_HEADER_LEVEL),
        orig = arg(ORIGINAL_OFFSETS),
        oo = arg(OVERLAPS),
        no = arg(OVERFLOW)
    ));

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                let ret = #path::py_try_new(
                    origin_type,
                    original_offsets,
                    overlaps.into_iter().map(Into::into).collect(),
                    overflow.map(Into::into),
                    half_offsets
                )?;
                Ok(ret.into())
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("origin_type", self.origin_type())?;
            //     ret.set_item("original_offsets", self.original_offsets())?;
            //     ret.set_item("overlaps", self.overlaps())?;
            //     ret.set_item("overflow", self.overflow())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_repair_diagnostics(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let demoted = DocArgROIvar::new_ivar_ro(
        "demoted",
        PyList::new1(PyAlias::new_std_keyword()),
        "Standard keys which were demoted.",
        |_, _| quote!(self.0.demoted.clone()),
    );

    let promoted = DocArgROIvar::new_ivar_ro(
        "promoted",
        PyList::new1(PyAlias::new_pseudo_non_std_keyword()),
        "Non-standard keys which were promoted.",
        |_, _| quote!(self.0.promoted.clone()),
    );

    let subbed = DocArgROIvar::new_ivar_ro(
        "subbed",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Standard keys which had values that were edited by substitution.",
        |_, _| quote!(self.0.subbed.clone()),
    );

    let replaced = DocArgROIvar::new_ivar_ro(
        "replaced",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Standard keys which had values that were replaced.",
        |_, _| quote!(self.0.replaced.clone()),
    );

    let renamed = DocArgROIvar::new_ivar_ro(
        "renamed",
        PyList::new1(PyTuple::new1(PyAlias::new_any_keyword()).add(PyAlias::new_any_keyword())),
        "Keys which were renamed. The first element of the pair is the original name.",
        |_, _| quote!(self.0.renamed.clone()),
    );

    let renamed_non_unique = DocArgROIvar::new_ivar_ro(
        "renamed_non_unique",
        PyList::new1(PyTuple::new1(PyAlias::new_any_keyword()).add(PyAlias::new_any_keyword())),
        "Standard which were renamed. The first element of the pair is the original name.",
        |_, _| quote!(self.0.renamed_non_unique.clone()),
    );

    let ignored = DocArgROIvar::new_ivar_ro(
        "ignored",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Standard keys which were ignored.",
        |_, _| quote!(self.0.ignored.clone()),
    );

    let removed = DocArgROIvar::new_ivar_ro(
        "removed",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Standard keys which were removed.",
        |_, _| quote!(self.0.removed.clone()),
    );

    let promoted_non_unique = DocArgROIvar::new_ivar_ro(
        "promoted_non_unique",
        PyList::new1(
            PyTuple::new1(PyAlias::new_pseudo_non_std_keyword())
                .add(PyAlias::new_ne_truncated_str()),
        ),
        "Non-standard keys which collided with a standard key when promoted.",
        |_, _| quote!(self.0.promoted_non_unique.clone()),
    );

    let appended_non_unique = DocArgROIvar::new_ivar_ro(
        "appended_non_unique",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Appended keys which collided with an existing standard key.",
        |_, _| quote!(self.0.appended_non_unique.clone()),
    );

    let args = [
        demoted,
        promoted,
        subbed,
        replaced,
        renamed,
        renamed_non_unique,
        ignored,
        removed,
        promoted_non_unique,
        appended_non_unique,
    ];
    let doc = DocString::new_class("Diagnostic output from repairing the keyword list.").args(args);
    let inner_args = doc.idents();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("event_width", self.event_width())?;
            //     ret.set_item("event_data_remainder", self.event_data_remainder())?;
            //     ret.set_item("tot_event_mismatch", self.tot_event_mismatch())?;
            //     ret.set_item("overrange_columns", self.overrange_columns())?;
            //     ret.set_item("intra_segment_dark_bytes", self.intra_segment_dark_bytes())?;
            //     ret.set_item("post_dataset_dark_bytes", self.post_dataset_dark_bytes())?;
            //     ret.set_item("file_crc", self.file_crc())?;
            //     ret.set_item("computed_crc", self.computed_crc())?;
            //     ret.set_item("dataset_len", self.dataset_len())?;
            //     ret.set_item("next_dataset_offset", self.next_dataset_offset())?;
            //     ret.set_item("next_dataset_manually_scanned", self.next_dataset_manually_scanned())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_read_dataset_diagnostics(input: TokenStream) -> TokenStream {
    const NEXT_DATASET_OFFSET: &str = "next_dataset_offset";
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let event_width = DocArgROIvar::new_ivar_ro(
        "event_width",
        PyOpt::new1(PyInt::new_nonzero_nbytes()),
        "The width of one event in bytes (if not ASCII delimited and non-zero).",
        |_, _| quote!(self.0.event_width.clone()),
    );

    let event_data_remainder = DocArgROIvar::new_ivar_ro(
        "event_data_remainder",
        PyOpt::new1(PyInt::new_nbytes()),
        "The remainder after dividing length of DATA by event width.",
        |_, _| quote!(self.0.event_data_remainder.clone()),
    );

    let tot_event_mismatch = DocArgROIvar::new_ivar_ro(
        "tot_event_mismatch",
        PyOpt::new1(PyBool::default()),
        format!("{TRUE} if {TOT} does not match the number of events computed via event width."),
        |_, _| quote!(self.0.tot_event_mismatch.clone()),
    );

    let truncated_columns = DocArgROIvar::new_ivar_ro(
        "overrange_columns",
        PyList::new_overrange_columns(),
        format!(
            "Columns for which at least one event was out of range via {PNR}. \
             Each index corresponds to a column in {DATA}. Elements will be \
             {NONE} if not overrange at all, otherwise the first integer \
             is the first row that is overrange and the second boolean is \
             {TRUE} if the value was truncated."
        ),
        |_, _| quote!(self.0.overrange_columns.clone()),
    );

    let intra_seg_dark = DocArg::new_intra_segment_dark_bytes_param().into_ro(|_, _| {
        quote!(
            self.0
                .intra_segment_dark_bytes
                .iter()
                .cloned()
                .map(Into::into)
                .collect()
        )
    });

    let post_dataset_dark = DocArg::new_param(
        "post_dataset_dark_bytes",
        PyOpt::new1(PyAlias::new_dark_bytes()),
        "Unparsed bytes between the end of this dataset and the beginning of the \
         next.",
    )
    .into_ro(|_, _| quote!(self.0.post_dataset_dark_bytes.clone()));

    let file_crc = DocArg::new_file_crc_param().into_ro(|_, _| quote!(self.0.file_crc.clone()));

    let comp_crc = DocArg::new_computed_crc_param().into_ro(|_, _| quote!(self.0.computed_crc));

    let dataset_len = DocArg::new_ivar_ro(
        "dataset_len",
        PyInt::new_nbytes(),
        "The length of the entire dataset in bytes.",
        |_, _| quote!(self.0.dataset_len),
    );

    let next_dataset_offset = DocArg::new_ivar_ro(
        NEXT_DATASET_OFFSET,
        PyOpt::new1(PyInt::new_dataset_offset()),
        format!(
            "The offset of the next dataset if it exists. This can be \
             obtained either from {NEXTDATA} or by manually scanning the \
             file for the next dataset. Will be {NONE} if this is the last \
             dataset in the FCS file."
        ),
        |_, _| quote!(self.0.next_dataset_offset),
    );

    let next_dataset_manually_scanned = DocArg::new_ivar_ro(
        "next_dataset_manually_scanned",
        PyBool::default(),
        format!(
            "{TRUE} if the value of {} was found by manually scanning the file.",
            arg(NEXT_DATASET_OFFSET),
        ),
        |_, _| quote!(self.0.next_dataset_manually_scanned),
    );

    let read_data_ns = DocArgROIvar::new_ivar_ro(
        "read_data_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent reading {DATA}."),
        |_, _| quote!(self.0.read_data_ns),
    );

    let check_range_ns = DocArgROIvar::new_ivar_ro(
        "check_range_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent checking {DATA} against {PNR}."),
        |_, _| quote!(self.0.check_range_ns),
    );

    let read_other_analysis_ns = DocArgROIvar::new_ivar_ro(
        "read_other_analysis_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent reading {OTHER} and/or {ANALYSIS}."),
        |_, _| quote!(self.0.read_other_analysis_ns),
    );

    let read_crc_ns = DocArgROIvar::new_ivar_ro(
        "read_crc_ns",
        RsInt::U128,
        "Number of nanoseconds spent computing the CRC.",
        |_, _| quote!(self.0.read_crc_ns),
    );

    let read_dark_bytes_ns = DocArgROIvar::new_ivar_ro(
        "read_dark_bytes_ns",
        RsInt::U128,
        "Number of nanoseconds spent reading dark bytes.",
        |_, _| quote!(self.0.read_dark_bytes_ns),
    );

    let scan_next_ns = DocArgROIvar::new_ivar_ro(
        "scan_next_ns",
        RsInt::U128,
        "Number of nanoseconds spent scanning for the next dataset.",
        |_, _| quote!(self.0.scan_next_ns),
    );

    let args = [
        event_width,
        event_data_remainder,
        tot_event_mismatch,
        truncated_columns,
        intra_seg_dark,
        post_dataset_dark,
        file_crc,
        comp_crc,
        dataset_len,
        next_dataset_offset,
        next_dataset_manually_scanned,
        read_data_ns,
        check_range_ns,
        read_other_analysis_ns,
        read_crc_ns,
        read_dark_bytes_ns,
        scan_next_ns,
    ];
    let doc =
        DocString::new_class(format!("Diagnostic output from reading {DATA} segment.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    event_width,
                    event_data_remainder,
                    tot_event_mismatch,
                    overrange_columns,
                    intra_segment_dark_bytes.into_iter().map(Into::into).collect(),
                    post_dataset_dark_bytes,
                    file_crc,
                    computed_crc,
                    dataset_len,
                    next_dataset_offset,
                    next_dataset_manually_scanned,
                    read_data_ns,
                    check_range_ns,
                    read_other_analysis_ns,
                    read_crc_ns,
                    read_dark_bytes_ns,
                    scan_next_ns
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("event_width", self.event_width())?;
            //     ret.set_item("event_data_remainder", self.event_data_remainder())?;
            //     ret.set_item("tot_event_mismatch", self.tot_event_mismatch())?;
            //     ret.set_item("overrange_columns", self.overrange_columns())?;
            //     ret.set_item("intra_segment_dark_bytes", self.intra_segment_dark_bytes())?;
            //     ret.set_item("post_dataset_dark_bytes", self.post_dataset_dark_bytes())?;
            //     ret.set_item("file_crc", self.file_crc())?;
            //     ret.set_item("computed_crc", self.computed_crc())?;
            //     ret.set_item("dataset_len", self.dataset_len())?;
            //     ret.set_item("next_dataset_offset", self.next_dataset_offset())?;
            //     ret.set_item("next_dataset_manually_scanned", self.next_dataset_manually_scanned())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_intra_segment_dark_bytes(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let flank_path = parse_quote!(fireflow_core::core::FlankingSegmentName);
    let flank_name_pt = PyAlias::new_py(["typing"], "FlankingSegmentName").rstype(flank_path);

    let prev = DocArgROIvar::new_ivar_ro(
        "prev",
        flank_name_pt.clone(),
        "Identifier for the segment immediately prior.",
        |_, _| quote!(self.0.prev),
    );

    let next = DocArgROIvar::new_ivar_ro(
        "next",
        flank_name_pt,
        "Identifier for the segment immediately after.",
        |_, _| quote!(self.0.next),
    );

    let begin = DocArgROIvar::new_ivar_ro(
        "begin",
        PyInt::new_abs_offset(),
        "The starting offset of this region.",
        |_, _| quote!(self.0.begin),
    );

    let end = DocArgROIvar::new_ivar_ro(
        "end",
        PyInt::new_abs_offset(),
        "The final offset of this region (one greater than offset of the last byte).",
        |_, _| quote!(self.0.end),
    );

    let bytes = DocArgROIvar::new_ivar_ro(
        "bytes",
        PyAlias::new_dark_bytes(),
        "The byte contents of this region.",
        |_, _| quote!(self.0.bytes.clone()),
    );

    let args = [prev, next, begin, end, bytes];
    let doc = DocString::new_class("Unparsed bytes which are between two segments in an FCS file.")
        .args(args);
    let inner_args = doc.idents();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("prev", self.prev())?;
            //     ret.set_item("next", self.next())?;
            //     ret.set_item("start", self.start())?;
            //     ret.set_item("end", self.end())?;
            //     ret.set_item("bytes", self.bytes())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_keyword_version_score(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let param = |argname, doc| {
        DocArgROIvar::new_ivar_ro(argname, RsInt::Usize, doc, |n, _| quote!(self.0.#n))
    };

    let good_req = param(
        "good_req",
        "Number of required keywords expected to be in this version and found.",
    );

    let good_opt = param(
        "good_opt",
        "Number of optional keywords expected to be in this version and found.",
    );

    let drop = param(
        "drop",
        "Number of keywords (opt or req) that must be dropped for this version.",
    );

    let missing_opt = param(
        "missing_opt",
        "Number of optional keywords that are missing in this version.",
    );

    let missing_req = param(
        "missing_req",
        "Number of required keywords that are missing in this version.",
    );

    let missing_absent = param(
        "missing_absent",
        "Number of keywords that are expected to be missing for this version.",
    );

    let incompatible_width = DocArgROIvar::new_ivar_ro(
        "incompatible_widths",
        PyBool::default(),
        format!(
            "The {PNB} values are incompatible with this version. \
             This will only be {TRUE} if version is 2.0 and 3.0 and the \
             {PNB} values contain multiple widths across them."
        ),
        |n, _| quote!(self.0.#n),
    );

    let args = [
        good_req,
        good_opt,
        drop,
        missing_opt,
        missing_req,
        missing_absent,
        incompatible_width,
    ];
    let doc =
        DocString::new_class("Score generated when guessing version from keywords.").args(args);
    let inner_args = doc.idents();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self) -> hashbrown::HashMap<String, usize> {
            //     let mut ret = hashbrown::HashMap::new();
            //     ret.insert("good_req".into(), self.0.good_req);
            //     ret.insert("good_opt".into(), self.0.good_opt);
            //     ret.insert("drop".into(), self.0.drop);
            //     ret.insert("missing_opt".into(), self.0.missing_opt);
            //     ret.insert("missing_req".into(), self.0.missing_req);
            //     ret.insert("missing_absent".into(), self.0.missing_absent);
            //     ret
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_offsets_overflow(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();
    let sname = name.to_string();

    let offsets_pt = match sname.as_str() {
        "HeaderOffsetsOverflow" => PyAlias::new_header_named_offsets(),
        "TextOffsetsOverflow" => PyAlias::new_text_named_offsets(),
        "SuppOffsetsOverflow" => PyAlias::new_supp_text_named_offsets(),
        _ => panic!("incompatible overflow type"),
    };

    let offsets = DocArg::new_param("offsets", offsets_pt, "The offsets for this overflow")
        .into_ro(|_, _| quote!(self.0.offsets));

    let overflow = DocArg::new_param(
        "overflow",
        PyInt::new_nonzero_nbytes(),
        "The size of the overflow in bytes",
    )
    .into_ro(|_, _| quote!(self.0.overflow));

    let dataset_len = DocArg::new_param(
        "dataset_len",
        PyInt::new_nbytes(),
        "The length of the dataset that was exceeded.",
    )
    .into_ro(|_, _| quote!(self.0.dataset_len));

    let bound_is_nextdata = DocArg::new_param(
        "bound_is_nextdata",
        PyBool::default(),
        format!(
            "{TRUE} if the dataset length was determine by {NEXTDATA}; \
             {FALSE} if determine by end of file"
        ),
    )
    .into_ro(|_, _| quote!(self.0.bound_is_nextdata));

    let args = [offsets, overflow, dataset_len, bound_is_nextdata];
    let doc = DocString::new_class(format!(
        "An offset pair which exceeded {NEXTDATA} or end of file"
    ))
    .args(args);
    let inner_args = doc.idents();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("offsets", self.offsets())?;
            //     ret.set_item("overflow", self.overflow())?;
            //     ret.set_item("datset_len", self.dataset_len())?;
            //     ret.set_item("bound_is_nextdata", self.bound_is_nextdata())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_offsets_overlap(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();
    let sname = name.to_string();

    let (desc, offsets_pt0, offsets_pt1) = match sname.as_str() {
        "HeaderToHeaderOffsetsOverlap" => (
            format!("Overlap between offset pairs from {HEADER}."),
            PyAlias::new_header_named_offsets(),
            PyAlias::new_header_named_offsets(),
        ),
        "TextToHeaderOffsetsOverlap" => (
            format!(
                "Overlap between an offsets from {HEADER} \
                 and an offsets from {TEXT}."
            ),
            PyAlias::new_text_named_offsets(),
            PyAlias::new_header_named_offsets(),
        ),
        "SuppToHeaderOffsetsOverlap" => (
            format!(
                "Overlap between supplemental {TEXT} offsets and \
                 offsets from {HEADER}."
            ),
            PyAlias::new_supp_text_named_offsets(),
            PyAlias::new_header_named_offsets(),
        ),
        "TextToHeaderOrSuppOffsetsOverlap" => (
            format!(
                "Overlap between {TEXT} offset pair and {HEADER} \
                 or supp {TEXT} pair."
            ),
            PyAlias::new_text_named_offsets(),
            PyAlias::new_header_or_supp_named_offsets(),
        ),
        _ => panic!("incompatible overlap type"),
    };

    let offsets0 = DocArg::new_param(
        "offsets0",
        offsets_pt0,
        "The first offset pair in this overlap",
    )
    .into_ro(|_, _| quote!(self.0.offsets0));

    let offsets1 = DocArg::new_param(
        "offsets1",
        offsets_pt1,
        "The second offset pair in this overlap",
    )
    .into_ro(|_, _| quote!(self.0.offsets1));

    let overlap = DocArg::new_param(
        "overlap",
        PyInt::new_nonzero_nbytes(),
        "The size of the overlap in bytes",
    )
    .into_ro(|_, _| quote!(self.0.overlap));

    let args = [offsets0, offsets1, overlap];
    let doc = DocString::new_class(desc).args(args);
    let inner_args = doc.idents();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("offsets0", self.offsets0())?;
            //     ret.set_item("offsets1", self.offsets1())?;
            //     ret.set_item("overlap", self.overlap())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_std_diagnostics(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let optional = DocArgROIvar::new_ivar_ro(
        "optional",
        PyAlias::new_dropped_std_keywords(),
        "Optional standard keywords which failed parsing and were dropped.",
        |_, _| quote!(self.0.optional.clone()),
    );

    let hyper_par = DocArgROIvar::new_ivar_ro(
        "hyper_par",
        PyAlias::new_dropped_std_keywords(),
        format!(
            "Measurement keywords which are part of the standard but have an index outside {PAR}."
        ),
        |_, _| quote!(self.0.hyper_par.clone()),
    );

    let hyper_gate = DocArgROIvar::new_ivar_ro(
        "hyper_gate",
        PyAlias::new_dropped_std_keywords(),
        format!("Gating keywords which are part of the standard but have an index outside {GATE}."),
        |_, _| quote!(self.0.hyper_gate.clone()),
    );

    let other_version = DocArgROIvar::new_ivar_ro(
        "other_version",
        PyAlias::new_dropped_std_keywords(),
        "Keywords which are from a different FCS version.",
        |_, _| quote!(self.0.other_version.clone()),
    );

    let timestep = DocArgROIvar::new_ivar_ro(
        "timestep",
        PyOpt::new1(PyAlias::new_ne_str()),
        format!("Unused {TIMESTEP} keyword"),
        |_, _| quote!(self.0.timestep.clone()),
    );

    let undemoted_pseudostandard = DocArgROIvar::new_ivar_ro(
        "undemoted_pseudostandard",
        PyList::new1(
            PyTuple::new1(PyAlias::new_pseudo_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        format!(
            "Pseudo-standard keywords that could not be demoted. \
             These start with at least two {DOLLAR_STR} characters."
        ),
        |_, _| quote!(self.0.undemoted_pseudostandard.clone()),
    );

    let dedup_names = DocArgROIvar::new_ivar_ro(
        "dedup_names",
        PyList::new1(PyOpt::new1(PyAlias::new_shortname())),
        format!("Original {PNN} if they were renamed."),
        |_, _| quote!(self.0.dedup_names.clone()),
    );

    let scale = DocArgROIvar::new_ivar_ro(
        "scale",
        PyList::new1(PyAlias::new_scale_fix()),
        format!("Diagnostic data from parsing {PNE} keywords."),
        |_, _| quote!(self.0.scale.clone()),
    );

    let gate_scale = DocArgROIvar::new_ivar_ro(
        "gate_scale",
        PyList::new1(PyAlias::new_gate_scale_fix()),
        format!("Diagnostic data from parsing {GME} keywords."),
        |_, _| quote!(self.0.gate_scale.clone()),
    );

    let trimmed = DocArgROIvar::new_ivar_ro(
        "trimmed",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Keywords which had whitespace between commas trimmed.",
        |_, _| quote!(self.0.trimmed.clone()),
    );

    let tmp_opt_pairs = DocArgROIvar::new_ivar_ro(
        "temporal_optical_pairs",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Optical keys that were found in the temporal measurement.",
        |_, _| quote!(self.0.temporal_optical_pairs.clone()),
    );

    let timestep_added = DocArgROIvar::new_ivar_ro(
        "timestep_added",
        PyBool::default(),
        format!("{TRUE} if {TIMESTEP} was missing and added via configuration."),
        |_, _| quote!(self.0.timestep_added),
    );

    let spillover_was_indexed = DocArgROIvar::new_ivar_ro(
        "spillover_was_indexed",
        PyOpt::new1(PyBool::default()),
        format!(
            "{TRUE} if {spillover} used indices rather than names.",
            spillover = Kw::Spillover.kw(),
        ),
        |_, _| quote!(self.0.spillover_was_indexed),
    );

    let btim_pattern = DocArgROIvar::new_ivar_ro(
        "btim_pattern",
        PyOpt::new1(PyStr::new_time_pattern()),
        format!("Alternative pattern used to parse {BTIM}."),
        |_, _| quote!(self.0.btim_pattern.clone()),
    );

    let etim_pattern = DocArgROIvar::new_ivar_ro(
        "etim_pattern",
        PyOpt::new1(PyStr::new_time_pattern()),
        format!("Alternative pattern used to parse {ETIM}."),
        |_, _| quote!(self.0.etim_pattern.clone()),
    );

    let date_pattern = DocArgROIvar::new_ivar_ro(
        "date_pattern",
        PyOpt::new1(PyStr::new_date_pattern()),
        format!("Alternative pattern used to parse {DATE}."),
        |_, _| quote!(self.0.date_pattern.clone()),
    );

    let begindatetime_pattern = DocArgROIvar::new_ivar_ro(
        "begindatetime_pattern",
        PyOpt::new1(PyStr::default()),
        format!("Alternative pattern used to parse {BEGINDATETIME}."),
        |_, _| quote!(self.0.begindatetime_pattern.clone()),
    );

    let enddatetime_pattern = DocArgROIvar::new_ivar_ro(
        "enddatetime_pattern",
        PyOpt::new1(PyStr::default()),
        format!("Alternative pattern used to parse {ENDDATETIME}."),
        |_, _| quote!(self.0.enddatetime_pattern.clone()),
    );

    let begindatetime_used_localtime = DocArgROIvar::new_ivar_ro(
        "begindatetime_used_localtime",
        PyOpt::new1(PyBool::default()),
        format!("{TRUE} if localtime was used when parsing {BEGINDATETIME}."),
        |_, _| quote!(self.0.begindatetime_used_localtime),
    );

    let enddatetime_used_localtime = DocArgROIvar::new_ivar_ro(
        "enddatetime_used_localtime",
        PyOpt::new1(PyBool::default()),
        format!("{TRUE} if localtime was used when parsing {ENDDATETIME}."),
        |_, _| quote!(self.0.enddatetime_used_localtime),
    );

    let last_modified_pattern = DocArgROIvar::new_ivar_ro(
        "last_modified_pattern",
        PyOpt::new1(PyStr::default()),
        format!(
            "Alternative pattern used to parse {}.",
            Kw::LastModified.kw()
        ),
        |_, _| quote!(self.0.last_modified_pattern.clone()),
    );

    let read_std_ns = DocArgROIvar::new_ivar_ro(
        "read_std_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent standardizing {TEXT}."),
        |_, _| quote!(self.0.read_std_ns),
    );

    let schema_diagnostics = DocArg::new_data_schema_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.schema_diagnostics.clone().into()));

    let doc =
        DocString::new_class(format!("Diagnostic output from {TEXT} standardization.")).args([
            optional,
            hyper_par,
            hyper_gate,
            other_version,
            timestep,
            undemoted_pseudostandard,
            dedup_names,
            scale,
            gate_scale,
            trimmed,
            tmp_opt_pairs,
            timestep_added,
            spillover_was_indexed,
            btim_pattern,
            etim_pattern,
            date_pattern,
            begindatetime_pattern,
            enddatetime_pattern,
            begindatetime_used_localtime,
            enddatetime_used_localtime,
            last_modified_pattern,
            read_std_ns,
            schema_diagnostics,
        ]);
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("optional", self.optional())?;
            //     ret.set_item("pseudostandard", self.pseudostandard())?;
            //     ret.set_item("hyper_par", self.hyper_par())?;
            //     ret.set_item("hyper_gate", self.hyper_gate())?;
            //     ret.set_item("other_version", self.other_version())?;
            //     ret.set_item("timestep", self.timestep())?;
            //     ret.set_item("dedup_names", self.dedup_names())?;
            //     ret.set_item("scale", self.scale())?;
            //     ret.set_item("gate_scale", self.gate_scale())?;
            //     ret.set_item("trimmed", self.trimmed())?;
            //     ret.set_item("temporal_optical_pairs", self.temporal_optical_pairs())?;
            //     ret.set_item("timestep_added", self.timestep_added())?;
            //     ret.set_item("spillover_was_indexed", self.spillover_was_indexed())?;
            //     ret.set_item("btim_pattern", self.btim_pattern())?;
            //     ret.set_item("etim_pattern", self.etim_pattern())?;
            //     ret.set_item("date_pattern", self.date_pattern())?;
            //     ret.set_item("begindatetime_pattern", self.begindatetime_pattern())?;
            //     ret.set_item("enddatetime_pattern", self.enddatetime_pattern())?;
            //     ret.set_item("begindatetime_used_localtime", self.begindatetime_used_localtime())?;
            //     ret.set_item("enddatetime_used_localtime", self.enddatetime_used_localtime())?;
            //     ret.set_item("last_modified_pattern", self.last_modified_pattern())?;
            //     ret.set_item("schema_diagnostics", self.schema_diagnostics().dict(py)?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_data_schema_diagnostics(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let truncated_columns = DocArgROIvar::new_ivar_ro(
        "truncated_columns",
        PyList::new1(PyOpt::new1(PyFloat::new_text_range())),
        format!(
            "Original values of {PNR} if they were truncated. Length of list will \
             be equal to {PAR}."
        ),
        |_, _| quote!(self.0.truncated_columns.clone()),
    );

    let original_int_width = DocArgROIvar::new_ivar_ro(
        "original_int_width",
        PyOpt::new1(RsInt::NonZeroU8),
        format!(
            "Original {PNB} value if was changed. Only applies to integer \
             schemas for 2.0/3.0. Will be {NONE} if {PNB} was explicitly \
             overridden."
        ),
        |_, _| quote!(self.0.original_int_width),
    );

    let original_byteord = DocArgROIvar::new_ivar_ro(
        "original_byteord",
        PyOpt::new1(PyList::new_byteord()),
        format!(
            "Original {BYTEORD} value if it was changed. Only applies to \
             integer schemas for 2.0/3.0."
        ),
        |_, _| quote!(self.0.original_byteord),
    );

    let ns = DocArgROIvar::new_ivar_ro(
        "read_schema_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent reading schema for {DATA}."),
        |_, _| quote!(self.0.read_schema_ns),
    );

    let doc = DocString::new_class("Diagnostic output from creating data schema.").args([
        truncated_columns,
        original_int_width,
        original_byteord,
        ns,
    ]);
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("truncated_columns", self.truncated_columns())?;
            //     ret.set_item("original_int_width", self.original_int_width())?;
            //     ret.set_item("original_byteord", self.original_byteord())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_dataset_offsets(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let make_origin = |argname, argseg: AnySegment| {
        DocArg::new_param(
            argname,
            PyClass::new_py(["api"], "TEXTOffsetsOrigin"),
            format!(
                "The origin of the offsets that were actually used to read {seg}.",
                seg = argseg.name(),
            ),
        )
        .into_ro(|n, _| quote!(self.0.#n.clone().into()))
    };

    let data = DocArg::new_data_offsets_param("final_data_offsets", SegmentSrc::Any)
        .into_ro(|_, _| quote!(self.0.final_data));
    let analysis =
        DocArg::new_analysis_offsets_param("final_analysis_offsets", SegmentSrc::Any, false)
            .into_ro(|_, _| quote!(self.0.final_analysis));
    let data_origin = make_origin("data_origin", AnySegment::Data);
    let analysis_origin = make_origin("analysis_origin", AnySegment::Analysis);

    let overlap = DocArg::new_param(
        "data_analysis_overlap",
        PyOpt::new1(PyInt::new_nonzero_nbytes()),
        format!("The overlap between {DATA} and {ANALYSIS} if applicable."),
    )
    .into_ro(|_, _| quote!(self.0.data_analysis_overlap));

    let args = [data, analysis, data_origin, analysis_origin, overlap];

    let doc =
        DocString::new_class(format!("Segments used to parse {DATA} and {ANALYSIS}")).args(args);
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("final_data_offsets", self.final_data_offsets())?;
            //     ret.set_item("final_analysis_offsets", self.final_analysis_offsets())?;
            //     ret.set_item("data_origin", self.data_origin())?;
            //     ret.set_item("analysis_origin", self.analysis_origin())?;
            //     ret.set_item("data_analysis_overlap", self.data_analysis_overlap())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_std_text_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let tot = DocArgROIvar::new_ivar_ro(
        "tot",
        PyOpt::new1(PyInt::new_int(RsInt::Usize).rstype(keyword_path("Tot"))),
        format!("Value of {TOT} from {TEXT}."),
        |_, _| quote!(self.0.tot.as_ref().copied()),
    );

    let dataset_offsets = DocArg::new_dataset_offsets_param()
        .into_ro(|_, _| quote!(self.0.dataset_offsets.clone().into()));

    let repair = DocArg::new_repair_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.repair_diagnostics.clone().into()));

    let std = DocArg::new_std_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.std_diagnostics.clone().into()));

    let flat = DocArg::new_flat_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.flat_diagnostics.clone().into()));

    let scores = DocArg::new_version_scores_param();

    let pseudo = DocArg::new_pstd_keywords_param("pseudostandard")
        .into_ro(|_, _| quote!(self.0.pseudostandard.clone().into()));

    let args = [tot, dataset_offsets, repair, std, flat, scores, pseudo];
    let doc =
        DocString::new_class(format!("Miscellaneous data when standardizing {TEXT}.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    tot,
                    dataset_offsets.into(),
                    std_diagnostics.into(),
                    flat_diagnostics.into(),
                    repair_diagnostics.into(),
                    version_scores.map(|(a, b, c, d)| (a.into(), b.into(), c.into(), d.into())),
                    pseudostandard,
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     let vs = self
            //         .version_scores()
            //         .map(|(v20, v30, v31, v32)| {
            //              (v20.dict(), v30.dict(), v31.dict(), v32.dict())
            //         });
            //     ret.set_item("tot", self.tot())?;
            //     ret.set_item("dataset_offsets", self.dataset_offsets().dict(py)?)?;
            //     ret.set_item("std_diagnostics", self.std_diagnostics().dict(py)?)?;
            //     ret.set_item("flat_diagnostics", self.flat_diagnostics().dict(py)?)?;
            //     ret.set_item("version_scores", vs)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_std_dataset_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let dataset = DocArgROIvar::new_dataset_ivar(true);

    let flat = DocArg::new_flat_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.flat_diagnostics.clone().into()));

    let scores = DocArg::new_version_scores_param();

    let repair = DocArg::new_repair_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.repair_diagnostics.clone().into()));

    let pseudo = DocArg::new_pstd_keywords_param("pseudostandard")
        .into_ro(|_, _| quote!(self.0.pseudostandard.clone().into()));

    let args = [dataset, flat, scores, repair, pseudo];

    let doc =
        DocString::new_class(format!("Miscellaneous data when standardizing {TEXT}.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    dataset.into(),
                    flat_diagnostics.into(),
                    version_scores.map(|(a, b, c, d)| (a.into(), b.into(), c.into(), d.into())),
                    repair_diagnostics.into(),
                    pseudostandard
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     let vs = self
            //         .version_scores()
            //         .map(|(v20, v30, v31, v32)| {
            //              (v20.dict(), v30.dict(), v31.dict(), v32.dict())
            //         });
            //     ret.set_item("dataset", self.dataset().dict(py)?)?;
            //     ret.set_item("flat_diagnostics", self.flat_diagnostics().dict(py)?)?;
            //     ret.set_item("version_scores", vs)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_std_dataset_with_kws_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let dataset_offsets = DocArg::new_dataset_offsets_param()
        .into_ro(|_, _| quote!(self.0.dataset_offsets.clone().into()));
    let std = DocArg::new_std_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.std_diagnostics.clone().into()));
    let dataset = DocArg::new_dataset_diagnostics_param()
        .into_ro(|_, _| quote!(self.0.dataset_diagnostics.clone().into()));

    let doc = DocString::new_class(format!(
        "Miscellaneous data when standardizing {TEXT} from keywords."
    ))
    .args([dataset_offsets, std, dataset]);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    dataset_offsets.into(),
                    std_diagnostics.into(),
                    dataset_diagnostics.into(),
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("dataset_offsets", self.dataset_offsets().dict(py)?)?;
            //     ret.set_item("std_diagnostics", self.std_diagnostics().dict(py)?)?;
            //     ret.set_item("dataset_diagnostics", self.dataset_diagnostics().dict(py)?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_new_std_dataset_with_kws_output(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let dataset = DocArgROIvar::new_dataset_ivar(true);

    let header = DocArgROIvar::new_ivar_ro(
        "header",
        PyClass::new_py(["api"], "FinalHeaderOffsets"),
        format!("(Possibly modified) offsets used to parse {HEADER}."),
        |_, _| quote!(self.0.header.clone().into()),
    );

    let args = [dataset, header];
    let doc = DocString::new_class(format!(
        "Output of using keywords to crate new standardized {TEXT} and {DATA}."
    ))
    .args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(dataset.into(), header.into()).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("dataset", self.dataset().dict(py)?)?;
            //     ret.set_item("header", self.header().dict(py)?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_header_supp(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let header = DocArg::new_header_param().into_ro(|_, _| quote!(self.0.header.clone().into()));

    let supp = DocArg::new_param(
        "supp_text",
        PyClass::new_py(["api"], "SuppTEXTOffsetsOutput"),
        format!("The supplemental {TEXT} offsets and associated parse data."),
    )
    .into_ro(|_, _| quote!(self.0.supp_text.clone().into()));

    let rstype = keyword_path("Nextdata");
    let nextdata = DocArgROIvar::new_ivar_ro(
        "nextdata",
        PyOpt::new1(PyInt::from(RsInt::U64).rstype(rstype)),
        format!("The value of {NEXTDATA}."),
        |_, _| quote!(self.0.nextdata),
    );

    let args = [header, supp, nextdata];

    let doc =
        DocString::new_class(format!("{HEADER} data and supplemental {TEXT} offsets.")).args(args);
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("header", self.header().dict(py)?)?;
            //     ret.set_item("supp_text", self.supp_text())?;
            //     ret.set_item("nextdata", self.nextdata())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_flat_text_diagnostics(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let header_supp = DocArgROIvar::new_ivar_ro(
        "header_supp",
        PyClass::new_py(["api"], "HeaderAndSuppOffsets"),
        format!("{HEADER} data and supplemental {TEXT} offsets."),
        |_, _| quote!(self.0.header_supp.clone().into()),
    );

    let primary_text_overflow = DocArg::new_param(
        "primary_text_overflow",
        PyInt::new_nbytes(),
        format!("The amount by which primary {TEXT} exceeds end of file."),
    )
    .into_ro(|_, _| quote!(self.0.primary_text_overflow));

    let header_overflows = DocArg::new_param(
        "header_overflows",
        PyList::new1(PyClass::new_py(["api"], "HeaderOffsetsOverflow")),
        format!("Offsets from {HEADER} which exceed {NEXTDATA} or end of file."),
    )
    .into_ro(|_, _| {
        quote!(
            self.0
                .header_overflows
                .iter()
                .cloned()
                .map(Into::into)
                .collect()
        )
    });

    let ns = DocArgROIvar::new_ivar_ro(
        "read_text_ns",
        RsInt::U128,
        format!("Number of nanoseconds spent reading {TEXT}."),
        |_, _| quote!(self.0.read_text_ns),
    );

    let primary_split = DocArgROIvar::new_ivar_ro(
        "primary_split",
        PyClass::new_py(["api"], "SplitTEXTDiagnostics"),
        format!("Additional parsing diagnostics for primary {TEXT}."),
        |_, _| quote!(self.0.primary_split.clone().into()),
    );

    let supp_split = DocArgROIvar::new_ivar_ro(
        "supp_split",
        PyOpt::new1(PyClass::new_py(["api"], "SplitTEXTDiagnostics")),
        format!("Additional parsing diagnostics for supplemental {TEXT}."),
        |_, _| quote!(self.0.supp_split.as_ref().map(|x| x.clone().into())),
    );

    let args = [
        header_supp,
        primary_text_overflow,
        header_overflows,
        ns,
        primary_split,
        supp_split,
    ];

    let doc = DocString::new_class(format!("Diagnostic data from parsing {TEXT}.")).args(args);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(
                    header_supp.into(),
                    primary_text_overflow,
                    header_overflows.into_iter().map(Into::into).collect(),
                    read_text_ns,
                    primary_split.into(),
                    supp_split.map(Into::into)
                ).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("header_supp", self.header_supp().dict(py)?)?;
            //     ret.set_item("primary_text_overflow", self.primary_text_overflow())?;
            //     ret.set_item("header_overflows", self.header_overflows())?;
            //     ret.set_item("byte_pairs", self.byte_pairs())?;
            //     ret.set_item("non_unique_std_keywords", self.non_unique_std_keywords())?;
            //     ret.set_item("non_unique_nonstd_keywords", self.non_unique_nonstd_keywords())?;
            //     ret.set_item("ignored_standard_keywords", self.ignored_standard_keywords())?;
            //     ret.set_item("keys_with_empty_trimmed_values", self.keys_with_empty_trimmed_values())?;
            //     ret.set_item("keys_with_trimmed_values", self.keys_with_trimmed_values())?;
            //     ret.set_item("primary_split", self.primary_split().dict(py)?)?;
            //     ret.set_item("supp_split", self.supp_split().map(|s| s.dict(py)).transpose()?)?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_split_text_diagnostics(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let delim = DocArgROIvar::new_ivar_ro(
        "delimiter",
        RsInt::U8,
        format!("Delimiter used to parse {TEXT}."),
        |_, _| quote!(self.0.delimiter),
    );

    let escaped = DocArgROIvar::new_ivar_ro(
        "escaped",
        PyBool::default(),
        format!("{TRUE} if delimiters were escaped."),
        |_, _| quote!(self.0.escaped),
    );

    let keys_with_non_utf8_values = DocArgROIvar::new_ivar_ro(
        "keys_with_non_utf8_values",
        PyList::new1(
            PyTuple::new1(PyAlias::new_any_keyword()).add(PyAlias::new_ne_truncated_bytes()),
        ),
        "Valid keys with non-UTF8 values.",
        |_, _| quote!(self.0.keys_with_non_utf8_values.clone()),
    );

    let values_with_non_ascii_keys = DocArgROIvar::new_ivar_ro(
        "values_with_non_ascii_keys",
        PyList::new1(
            PyTuple::new1(PyAlias::new_ne_truncated_bytes()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Valid values with non-ASCII keys.",
        |_, _| quote!(self.0.values_with_non_ascii_keys.clone()),
    );

    let byte_pairs = DocArgROIvar::new_ivar_ro(
        "byte_pairs",
        PyList::new1(
            PyTuple::new1(PyAlias::new_ne_truncated_bytes()).add(PyAlias::new_ne_truncated_bytes()),
        ),
        "Keywords with keys that are not ASCII or values that are not UTF-8.",
        |_, _| quote!(self.0.byte_pairs.clone()),
    );

    let non_unique_std = DocArgROIvar::new_ivar_ro(
        "non_unique_std_keywords",
        PyList::new1(
            PyTuple::new1(PyAlias::new_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        format!("Standard keys which already appeared in {TEXT} previously."),
        |_, _| quote!(self.0.non_unique_std_keywords.clone()),
    );

    let non_unique_pseudo = DocArgROIvar::new_ivar_ro(
        "non_unique_pstd_keywords",
        PyList::new1(
            PyTuple::new1(PyAlias::new_pseudo_std_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        format!("Pseudostandard keys which already appeared in {TEXT} previously."),
        |_, _| quote!(self.0.non_unique_pstd_keywords.clone()),
    );

    let non_unique_pseudo_non = DocArgROIvar::new_ivar_ro(
        "non_unique_pnonstd_keywords",
        PyList::new1(
            PyTuple::new1(PyAlias::new_pseudo_non_std_keyword())
                .add(PyAlias::new_ne_truncated_str()),
        ),
        format!("Pseudo-nonstandard keys which already appeared in {TEXT} previously."),
        |_, _| quote!(self.0.non_unique_pnonstd_keywords.clone()),
    );

    let non_unique_nonstd = DocArgROIvar::new_ivar_ro(
        "non_unique_nonstd_keywords",
        PyList::new1(
            PyTuple::new1(PyAlias::new_nonstd_keyword()).add(PyAlias::new_ne_truncated_str()),
        ),
        format!("Nonstandard keys which already appeared in {TEXT} previously."),
        |_, _| quote!(self.0.non_unique_nonstd_keywords.clone()),
    );

    let trimmed_empty = DocArgROIvar::new_ivar_ro(
        "keys_with_empty_trimmed_values",
        PyList::new1(
            PyTuple::new1(PyAlias::new_key_or_bytes()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Keys with empty values as a result of trimming whitespace.",
        |_, _| quote!(self.0.keys_with_empty_trimmed_values.clone()),
    );

    let trimmed = DocArgROIvar::new_ivar_ro(
        "keys_with_trimmed_values",
        PyList::new1(
            PyTuple::new1(PyAlias::new_key_or_bytes()).add(PyAlias::new_ne_truncated_str()),
        ),
        "Keys with values that are not empty after whitespace was trimmed off.",
        |_, _| quote!(self.0.keys_with_trimmed_values.clone()),
    );

    let keys_with_blank_values = DocArgROIvar::new_ivar_ro(
        "keys_with_blank_values",
        PyList::new1(PyAlias::new_ne_string_or_bytes()),
        "Keys which have blank values (relatively common).",
        |_, _| quote!(self.0.keys_with_blank_values.clone()),
    );

    let values_with_blank_keys = DocArgROIvar::new_ivar_ro(
        "values_with_blank_keys",
        PyList::new1(PyAlias::new_ne_string_or_bytes()),
        "Values which have blank keys (relatively rare).",
        |_, _| quote!(self.0.values_with_blank_keys.clone()),
    );

    let skipped_pairs = DocArgROIvar::new_ivar_ro(
        "empty_pairs",
        RsInt::Usize,
        "Number of key/value pairs that were skipped because both were blank.",
        |_, _| quote!(self.0.empty_pairs),
    );

    let tokens_with_boundary_delims = DocArgROIvar::new_ivar_ro(
        "tokens_with_boundary_delims",
        PyList::new1(PyAlias::new_ne_string_or_bytes()),
        "Tokens (keys or values) which have delimiters at their boundary.",
        |_, _| quote!(self.0.tokens_with_boundary_delims.clone()),
    );

    let last_odd_token = DocArgROIvar::new_ivar_ro(
        "last_odd_token",
        PyUnion::new_string_or_bytes(),
        "Last token if the number of tokens is odd (empty if not present).",
        |_, _| quote!(self.0.last_odd_token.clone()),
    );

    let has_even_delims = DocArgROIvar::new_ivar_ro(
        "has_even_delims",
        PyBool::default(),
        format!("{TRUE} if {TEXT} has an even number of delimiters."),
        |_, _| quote!(self.0.has_even_delims),
    );

    let extra_leading_delims = DocArgROIvar::new_ivar_ro(
        "extra_leading_delims",
        RsInt::Usize,
        format!("The number of delimiters at the front of {TEXT} (excluding the first)."),
        |_, _| quote!(self.0.extra_leading_delims),
    );

    let multibyte_encoded = DocArgROIvar::new_ivar_ro(
        "multibyte_encoded",
        PyBool::default(),
        format!("{TRUE} if {TEXT} was encoded with UTF-8, {FALSE} if encoded with Latin-1."),
        |_, _| quote!(self.0.multibyte_encoded),
    );

    let args = [
        delim,
        escaped,
        keys_with_non_utf8_values,
        values_with_non_ascii_keys,
        byte_pairs,
        non_unique_std,
        non_unique_pseudo,
        non_unique_pseudo_non,
        non_unique_nonstd,
        trimmed_empty,
        trimmed,
        keys_with_blank_values,
        values_with_blank_keys,
        skipped_pairs,
        tokens_with_boundary_delims,
        last_odd_token,
        has_even_delims,
        extra_leading_delims,
        multibyte_encoded,
    ];

    let doc = DocString::new_class(format!(
        "Diagnostic data when parsing a specific {TEXT} segment."
    ))
    .args(args);
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("delimiter", self.delimiter())?;
            //     ret.set_item("escaped", self.escaped())?;
            //     ret.set_item("keys_with_blank_values", self.keys_with_blank_values())?;
            //     ret.set_item("values_with_blank_keys", self.values_with_blank_keys())?;
            //     ret.set_item("skipped_pairs", self.skipped_pairs())?;
            //     ret.set_item("tokens_with_boundary_delims", self.tokens_with_boundary_delims())?;
            //     ret.set_item("last_odd_token", self.last_odd_token())?;
            //     ret.set_item("has_even_delims", self.has_even_delims())?;
            //     ret.set_item("extra_leading_delims", self.extra_leading_delims())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_dataset_summary(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let version = DocArgROIvar::new_version_ivar();

    let seg_len = |argname, which| {
        DocArgROIvar::new_ivar_ro(
            argname,
            PyInt::new_nbytes(),
            format!("Length of {which} (in bytes)"),
            |n, _| quote!(self.0.#n),
        )
    };

    let read_ns = |argname, desc| {
        DocArgROIvar::new_ivar_ro(argname, RsInt::U128, desc, |n, _| quote!(self.0.#n))
    };

    let text_len = seg_len("text_len", TEXT);
    let data_len = seg_len("data_len", DATA);
    let analysis_len = seg_len("analysis_len", ANALYSIS);

    let n_events = DocArgROIvar::new_ivar_ro(
        "n_events",
        RsInt::Usize,
        format!("Number of events ({TOT})"),
        |_, _| quote!(self.0.n_events),
    );

    let n_measurements = DocArgROIvar::new_ivar_ro(
        "n_measurements",
        RsInt::Usize,
        format!("Number of measurements ({PAR})"),
        |_, _| quote!(self.0.n_measurements),
    );

    let n_other = DocArgROIvar::new_ivar_ro(
        "n_other",
        RsInt::Usize,
        format!("Number of {OTHER} segments"),
        |_, _| quote!(self.0.n_other),
    );

    let others_len = DocArgROIvar::new_ivar_ro(
        "others_len",
        PyInt::new_nbytes(),
        format!("Total length of {OTHER} segments (in bytes)"),
        |_, _| quote!(self.0.others_len),
    );

    let datatype = DocArgROIvar::new_ivar_ro(
        "datatype",
        PyOpt::new1(PyAlias::new_datatype()),
        format!("The value of {DATATYPE}"),
        |_, _| quote!(self.0.datatype),
    );

    let dataset_offset =
        DocArg::new_dataset_offset_param(false).into_ro(|_, _| quote!(self.0.dataset_offset));

    let file_crc = DocArg::new_file_crc_param().into_ro(|_, _| quote!(self.0.file_crc.clone()));

    let comp_crc = DocArg::new_computed_crc_param().into_ro(|_, _| quote!(self.0.computed_crc));

    let read_header_ns = read_ns(
        "read_header_ns",
        format!("Number of nanoseconds spent reading {HEADER}."),
    );

    let read_text_ns = read_ns(
        "read_text_ns",
        format!("Number of nanoseconds spent reading {TEXT}."),
    );

    let read_schema_ns = read_ns(
        "read_schema_ns",
        format!("Number of nanoseconds spent reading the schema for {DATA}."),
    );

    let read_data_ns = read_ns(
        "read_data_ns",
        format!("Number of nanoseconds spent reading {DATA}."),
    );

    let check_range_ns = read_ns(
        "check_range_ns",
        format!("Number of nanoseconds spent checking {DATA} against {PNR}."),
    );

    let read_other_analysis_ns = read_ns(
        "read_other_analysis_ns",
        format!("Number of nanoseconds spent reading {OTHER} and/or {ANALYSIS}."),
    );

    let read_crc_ns = read_ns(
        "read_crc_ns",
        "Number of nanoseconds spent computing the CRC.".into(),
    );

    let read_dark_bytes_ns = read_ns(
        "read_dark_bytes_ns",
        "Number of nanoseconds spent reading dark bytes.".into(),
    );

    let scan_next_ns = read_ns(
        "scan_next_ns",
        "Number of nanoseconds spent scanning for the next dataset.".into(),
    );

    let args = [
        version,
        text_len,
        data_len,
        analysis_len,
        n_events,
        n_measurements,
        n_other,
        others_len,
        datatype,
        dataset_offset,
        file_crc,
        comp_crc,
        read_header_ns,
        read_text_ns,
        read_schema_ns,
        read_data_ns,
        check_range_ns,
        read_other_analysis_ns,
        read_crc_ns,
        read_dark_bytes_ns,
        scan_next_ns,
    ];

    let doc = DocString::new_class("High-level data describing an FCS dataset").args(args);
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }

            // /// Dump this class as a dictionary.
            // #[getter]
            // fn dict(&self, py: Python<'_>) -> PyResult<Py<pyo3::types::PyDict>> {
            //     let mut ret = pyo3::types::PyDict::new(py);
            //     ret.set_item("version", self.version())?;
            //     ret.set_item("text_len", self.text_len())?;
            //     ret.set_item("data_len", self.data_len())?;
            //     ret.set_item("analysis_len", self.analysis_len())?;
            //     ret.set_item("n_events", self.n_events())?;
            //     ret.set_item("n_measurements", self.n_measurements())?;
            //     ret.set_item("n_other", self.n_other())?;
            //     ret.set_item("others_len", self.others_len())?;
            //     ret.set_item("datatype", self.datatype())?;
            //     ret.set_item("dataset_offset", self.dataset_offset())?;
            //     ret.set_item("file_crc", self.file_crc())?;
            //     ret.set_item("computed_crc", self.computed_crc())?;
            //     Ok(ret.into())
            // }
        }
    };
    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_py_build_info(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let name = path.segments.last().unwrap().ident.clone();

    let version = DocArgROIvar::new_ivar_ro(
        "version",
        PyStr::default(),
        format!("The version of {PYREFLOW}"),
        |_, _| quote!(self.0.version.to_owned()),
    );

    let commit_hash = DocArgROIvar::new_ivar_ro(
        "commit_hash",
        PyOpt::new1(PyStr::default()),
        format!("The git commit hash of the code used to build {PYREFLOW}."),
        |_, _| quote!(self.0.commit_hash.map(|s: &str| s.to_owned())),
    );

    let build_date = DocArgROIvar::new_ivar_ro(
        "build_date",
        PyStr::default(),
        format!("The date {PYREFLOW} was built."),
        |_, _| quote!(self.0.build_date.to_owned()),
    );

    let rustc_version = DocArgROIvar::new_ivar_ro(
        "rustc_version",
        PyStr::default(),
        format!("The version of the Rust compiler used to build {PYREFLOW}."),
        |_, _| quote!(self.0.rustc_version.to_owned()),
    );

    let target = DocArgROIvar::new_ivar_ro(
        "target",
        PyStr::default(),
        format!("The OS and CPU architecture target for this build of {PYREFLOW}."),
        |_, _| quote!(self.0.target.to_owned()),
    );

    let is_debug = DocArgROIvar::new_ivar_ro(
        "is_debug",
        PyBool::default(),
        format!("{TRUE} if {PYREFLOW} was built using the debug profile."),
        |_, _| quote!(self.0.is_debug),
    );

    let opt_level = DocArgROIvar::new_ivar_ro(
        "opt_level",
        PyStr::default(),
        format!("The optimization level used when compiling {PYREFLOW}."),
        |_, _| quote!(self.0.opt_level.to_owned()),
    );

    let target_features = DocArgROIvar::new_ivar_ro(
        "target_features",
        PyStr::default(),
        format!("CPU features assumed when building {PYREFLOW}."),
        |_, _| quote!(self.0.target_features.to_owned()),
    );

    let args = [
        version,
        commit_hash,
        build_date,
        rustc_version,
        target,
        is_debug,
        opt_level,
        target_features,
    ];

    let doc = DocString::new_class(format!("Information for this build of {PYREFLOW}")).args(args);

    let (pyname, wrapped) = doc.as_impl_wrapped(&name, &path);
    let get_set_methods = doc.quoted_methods();

    let stub = doc.impl_class_stub(&name, false, None);
    let s = quote! {
        #stub

        #wrapped

        #[pymethods]
        impl #pyname {
            #[new]
            fn new() -> Self {
                fireflow_core::api::build_info().into()
            }

            #get_set_methods

            fn __deepcopy__(&self, _memo: &Bound<'_, pyo3::PyAny>) -> Self {
                self.clone()
            }
        }
    };
    s.into()
}

#[proc_macro]
pub fn impl_new_core(input: TokenStream) -> TokenStream {
    let info = parse_macro_input!(input as NewCoreInfo);
    let version = info.version;
    let vsu = version.short_underscore();
    let vs = version.short();

    let coretext_name = info.coretext_name;
    let coredataset_name = info.coredataset_name;
    let coretext_rstype = info.coretext_path;
    let coredataset_rstype = info.coredataset_path;

    let fun_name = format_ident!("try_new_{vsu}");
    let fun: Path = parse_quote!(#coretext_rstype::#fun_name);

    let meas: AnyDocArg = DocArg::new_paired_measurements_param(version).into();
    let layout: AnyDocArg = DocArg::new_data_schema_ivar(version).into();
    let data: AnyDocArg = DocArg::new_df_ivar().into();
    let analysis: AnyDocArg = DocArg::new_analysis_ivar().into();
    let others = DocArg::new_others_ivar().into();

    let mode = if version < Version::FCS3_2 {
        DocArg::new_kw_ivar(Kw::Mode, false).def_str("L")
    } else {
        DocArg::new_kw_ivar(Kw::Mode3_2, false).def_auto()
    };

    let cyt = if version < Version::FCS3_2 {
        DocArg::new_kw_ivar1(Kw::Cyt)
    } else {
        DocArg::new_kw_ivar(Kw::Cyt3_2, false)
    };

    let abrt = DocArg::new_kw_ivar1(Kw::Abrt);
    let com = DocArg::new_kw_ivar1(Kw::Com);
    let cells = DocArg::new_kw_ivar1(Kw::Cells);
    let exp = DocArg::new_kw_ivar1(Kw::Exp);
    let fil = DocArg::new_kw_ivar1(Kw::Fil);
    let inst = DocArg::new_kw_ivar1(Kw::Inst);
    let lost = DocArg::new_kw_ivar1(Kw::Lost);
    let op = DocArg::new_kw_ivar1(Kw::Op);
    let proj = DocArg::new_kw_ivar1(Kw::Proj);
    let smno = DocArg::new_kw_ivar1(Kw::Smno);
    let src = DocArg::new_kw_ivar1(Kw::Src);
    let sys = DocArg::new_kw_ivar1(Kw::Sys);
    let cytsn = DocArg::new_kw_ivar1(Kw::Cytsn);

    let unicode = DocArg::new_kw_ivar1(Kw::Unicode);

    let csvbits = DocArg::new_kw_ivar1(Kw::CSVBits);
    let cstot = DocArg::new_kw_ivar1(Kw::CSTot);
    let csvflags = DocArg::new_csvflags_ivar();

    let all_subset = [csvbits, cstot, csvflags];

    let last_modifier = DocArg::new_kw_ivar1(Kw::LastModifier);
    let last_mod_date = DocArg::new_kw_ivar1(Kw::LastModified);
    let originality = DocArg::new_kw_ivar1(Kw::Originality);

    let all_modified = [last_modifier, last_mod_date, originality];

    let plateid = DocArg::new_kw_ivar1(Kw::Plateid);
    let platename = DocArg::new_kw_ivar1(Kw::Platename);
    let wellid = DocArg::new_kw_ivar1(Kw::Wellid);

    let all_plate = [plateid, platename, wellid];

    let vol = DocArg::new_kw_ivar1(Kw::Vol);

    let comp_or_spill = match version {
        Version::FCS2_0 => DocArg::new_comp_ivar(true),
        Version::FCS3_0 => DocArg::new_comp_ivar(false),
        _ => DocArg::new_spillover_ivar(),
    };

    let flowrate = DocArg::new_kw_ivar1(Kw::Flowrate);

    let carrierid = DocArg::new_kw_ivar1(Kw::Carrierid);
    let carriertype = DocArg::new_kw_ivar1(Kw::Carriertype);
    let locationid = DocArg::new_kw_ivar1(Kw::Locationid);

    let all_carrier = [carrierid, carriertype, locationid];

    let unstainedcenters = DocArg::new_unstainedcenters_ivar();
    let unstainedinfo = DocArg::new_kw_ivar1(Kw::UnstainedInfo);

    let tr = DocArg::new_trigger_ivar();

    let all_timestamps = DocArg::new_timestamps_ivar();

    let all_datetimes = [
        DocArg::new_datetime_ivar(true),
        DocArg::new_datetime_ivar(false),
    ];

    let applied_gates = DocArg::new_applied_gates_ivar(version);

    let pseudo_nonstandard_keywords = DocArg::new_core_pseudo_nonstandard_keywords_ivar();
    let nonstandard_keywords = DocArg::new_core_nonstandard_keywords_ivar();

    let common_kws = [
        abrt,
        com,
        cells,
        exp,
        fil,
        inst,
        lost,
        op,
        proj,
        smno,
        src,
        sys,
        tr,
        applied_gates,
        pseudo_nonstandard_keywords,
        nonstandard_keywords,
    ];

    let all_kws: Vec<AnyDocArg> = match version {
        Version::FCS2_0 => [mode, cyt, comp_or_spill]
            .into_iter()
            .chain(all_timestamps)
            .chain(common_kws)
            .map(Into::into)
            .collect(),
        Version::FCS3_0 => [mode, cyt, comp_or_spill]
            .into_iter()
            .chain(all_timestamps)
            .chain([cytsn, unicode])
            .chain(all_subset)
            .chain(common_kws)
            .map(Into::into)
            .collect(),
        Version::FCS3_1 => [mode, cyt]
            .into_iter()
            .chain(all_timestamps)
            .chain([cytsn, comp_or_spill])
            .chain(all_modified)
            .chain(all_plate)
            .chain([vol])
            .chain(all_subset)
            .chain(common_kws)
            .map(Into::into)
            .collect(),
        Version::FCS3_2 => [cyt, mode]
            .into_iter()
            .chain(all_timestamps)
            .chain(all_datetimes)
            .chain([cytsn, comp_or_spill])
            .chain(all_modified)
            .chain(all_plate)
            .chain([vol])
            .chain(all_carrier)
            .chain([unstainedinfo, unstainedcenters, flowrate])
            .chain(common_kws)
            .map(Into::into)
            .collect(),
    };

    let meas_layout_args = [meas, layout];

    let coretext_doc = DocString::new_class(format!("Represents {TEXT} for an FCS {vs} file."))
        .args(meas_layout_args.clone())
        .args(all_kws.clone());

    let coredataset_doc =
        DocString::new_class(format!("Represents one dataset in an FCS {vs} file."))
            .args(meas_layout_args)
            .arg(data)
            .args(all_kws)
            .args([analysis, others]);

    let coretext_inner_args = coretext_doc.idents_into();

    let coretext_new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                let ret = #fun(#coretext_inner_args)
                    .group_with(fireflow_core::core::NewCoreTEXTSummary)
                    .resolve_nowarn()?;
                Ok(ret.into())
            }
        }
    };

    let coredataset_new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                let x = #fun(#coretext_inner_args)
                    .group_with(fireflow_core::core::NewCoreDatasetSummary)
                    .resolve_nowarn()?;
                let d = PyFCSDataFrame::try_from(data)?;
                Ok(x.into_coredataset(d.0, analysis, others)?.into())
            }
        }
    };

    let (_, coretext_q) =
        coretext_doc.into_impl_class(coretext_name, &coretext_rstype, coretext_new, None);

    let (_, coredataset_q) = coredataset_doc.into_impl_class(
        coredataset_name,
        &coredataset_rstype,
        coredataset_new,
        None,
    );

    quote! {
        #coretext_q
        #coredataset_q
    }
    .into()
}

#[proc_macro]
pub fn impl_core_version(input: TokenStream) -> TokenStream {
    let t = parse_macro_input!(input as Ident);
    let _ = split_ident_version_pycore(&t);
    let doc = DocString::new_ivar("Show the FCS version.", PyAlias::new_version());
    doc.into_impl_get(&t, "version", |_, _| quote!(self.0.fcs_version()))
        .into()
}

#[proc_macro]
pub fn impl_core_par(input: TokenStream) -> TokenStream {
    let t = parse_macro_input!(input as Ident);
    let _ = split_ident_version_pycore(&t);
    let doc = DocString::new_ivar(format!("The value for {PAR}."), RsInt::Usize);
    doc.into_impl_get(&t, "par", |_, _| quote!(self.0.par().0))
        .into()
}

#[proc_macro]
pub fn impl_core_standard_keywords(input: TokenStream) -> TokenStream {
    let ident = parse_macro_input!(input as Ident);
    let _ = split_ident_version_pycore(&ident);

    let req_or_opt_path = parse_quote!(fireflow_types::config::IncludeReqOrOpt);
    let root_or_meas_path = parse_quote!(fireflow_types::config::IncludeRootOrMeas);

    let req_or_opt = DocArg::new_param(
        "req_or_opt",
        PyAlias::new_py(["typing"], "ReqOrOpt").rstype(req_or_opt_path),
        "Selects if required, optional, or both keywords should be returned",
    )
    .def_str(tc::STD_KW_REQ_AND_OPT_LEVEL);

    let root_or_meas = DocArg::new_param(
        "root_or_meas",
        PyAlias::new_py(["typing"], "RootOrMeas").rstype(root_or_meas_path),
        "Selects if required, optional, or both keywords should be returned",
    )
    .def_str(tc::STD_KW_ROOT_AND_MEAS_LEVEL);

    let doc = DocString::new_method("Return standard keywords as string pairs.")
        .para(format!("Each key will be prefixed with {DOLLAR_STR}."))
        .para(format!(
            "This will not include {TOT}, {NEXTDATA}, or any of the \
             offset keywords since these only matter if the dataset is written.",
        ))
        .arg(req_or_opt)
        .arg(root_or_meas)
        .returns(DocReturn::new(PyDict::new_keywords()).desc("A list of standard keywords."));

    let stub = doc.impl_method_stub(&ident, "standard_keywords");
    let fun_args = doc.fun_args();
    let inner_args = doc.idents_into();
    let ret_path = doc.ret_path();
    quote! {
        #stub
        #[pymethods]
        impl #ident {
            #doc
            fn standard_keywords(&self, #fun_args) -> #ret_path {
                self.0.standard_keywords(#inner_args)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_set_tr_threshold(input: TokenStream) -> TokenStream {
    let t = parse_macro_input!(input as Ident);
    let _ = split_ident_version_pycore(&t);
    let p = DocArg::new_param("threshold", PyDecimal::default(), "The threshold to set.");
    let doc = DocString::new_method(format!("Set the threshold for {tr}.", tr = Kw::Tr.kw()))
        .arg(p)
        .returns(
            DocReturn::new(PyBool::default())
                .desc(format!("{TRUE} if trigger is set and was updated.")),
        );

    let fun_arg = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&t, "set_trigger_threshold");
    quote! {
        #stub
        #[pymethods]
        impl #t {
            #doc
            fn set_trigger_threshold(&mut self, #fun_arg) -> #ret_path {
                self.0.set_trigger_threshold(threshold)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_write_text(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let exc0 = PyException::new_segment_overflow(Some(version));
    let exc1 = PyException::new_other_overflow();

    let nextdata = PyInt::new_nextdata();
    let ret = DocReturn::new(nextdata)
        .exc([exc0, exc1])
        .desc(format!("the value of {NEXTDATA} as written to the dataset"));

    let doc = DocString::new_method(format!("Write {HEADER} and {TEXT} to path."))
        .arg(DocArg::new_path_param(false))
        .arg(DocArg::new_textdelim_param())
        .arg(DocArg::new_big_other_param())
        .arg(DocArg::new_compute_write_crc_param())
        .arg(DocArg::new_override_fil_param())
        .arg(DocArg::new_allow_non_std_time_name_param())
        .arg(DocArg::new_appendable_param())
        .arg(DocArg::new_append_param())
        .returns(ret);

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "write_text");

    quote! {
        #stub
        #[pymethods]
        impl #i {
            #doc
            fn write_text(&self, #fun_args) -> #ret_path {
                let tconf = fireflow_types::config::WriteTEXTInnerConfig::new(
                    delim,
                    big_other.into(),
                    compute_crc.into(),
                    override_fil.into(),
                    allow_non_std_time_name.into(),
                );
                let mconf = fireflow_types::config::WriteMultiConfig::new(
                    appendable.into(),
                    append.into(),
                );
                let conf = fireflow_core::config::WriteMultiTEXTConfig::new(
                    tconf,
                    mconf,
                );
                Ok(self.0.write_text(&path, &conf)?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_write_dataset(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let exc0 = PyException::new_segment_overflow(Some(version));
    let exc1 = PyException::new_other_overflow();

    let nextdata = PyInt::new_nextdata();
    let ret = DocReturn::new(nextdata).exc([exc0, exc1]).desc(format!(
        "the value of {NEXTDATA} which would point to next dataset if written"
    ));

    let doc = DocString::new_method("Write data as an FCS file.")
        .para(format!(
            "The resulting file will include {HEADER}, {TEXT}, {DATA}, \
             {ANALYSIS}, and {OTHER} as present in this class."
        ))
        .arg(DocArg::new_path_param(false))
        .arg(DocArg::new_textdelim_param())
        .arg(DocArg::new_big_other_param())
        .arg(DocArg::new_compute_write_crc_param())
        .arg(DocArg::new_override_fil_param())
        .arg(DocArg::new_allow_non_std_time_name_param())
        .arg(DocArg::new_allow_over_bitmask())
        .arg(DocArg::new_disallow_over_range())
        .arg(DocArg::new_row_buffer_size_param(false))
        .arg(DocArg::new_appendable_param())
        .arg(DocArg::new_append_param())
        .returns(ret);

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "write_dataset");

    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn write_dataset(&self, #fun_args) -> #ret_path {
                let tconf = fireflow_types::config::WriteTEXTInnerConfig::new(
                    delim,
                    big_other.into(),
                    compute_crc.into(),
                    override_fil.into(),
                    allow_non_std_time_name.into(),
                );
                let dconf = fireflow_types::config::WriteDatasetInnerConfig::new(
                    tconf,
                    allow_over_bitmask.into(),
                    disallow_over_range.into(),
                    row_buffer_size,
                );
                let mconf = fireflow_types::config::WriteMultiConfig::new(
                    appendable.into(),
                    append.into(),
                );
                let conf = fireflow_core::config::WriteMultiDatasetConfig::new(
                    dconf,
                    mconf,
                );
                self.0.write_dataset(&path, &conf).py_resolve_commutative()
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_all_shortnames_attr(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_pycore(&i).1;

    let doc = DocString::new_ivar(
        format!("Value of {PNN} for all measurements."),
        PyList::new1(PyAlias::new_shortname()),
    )
    .para("Strings are unique and cannot contain commas.");

    doc.into_impl_get_set(
        &i,
        "all_shortnames",
        true,
        |_, _| quote!(self.0.all_shortnames()),
        |n, _| quote!(Ok(self.0.set_all_shortnames(#n).map(|_| ())?)),
    )
    .into()
}

#[proc_macro]
pub fn impl_core_all_shortnames_maybe_attr(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_pycore(&i).1;

    let doc = DocString::new_ivar(
        format!("The possibly-empty values of {PNN} for all measurements."),
        PyList::new1(PyOpt::new1(PyAlias::new_shortname())),
    )
    .para(format!(
        "{PNN} is optional for this FCS version so values may be {NONE}."
    ));

    doc.into_impl_get_set(
        &i,
        "all_shortnames_maybe",
        true,
        |_, _| {
            quote! {
                let ns = self.0.shortnames_maybe();
                type_families::Functor::fmap(ns, |x| x.cloned())
            }
        },
        |n, _| quote!(Ok(self.0.set_measurement_shortnames_maybe(#n).map(|_| ())?)),
    )
    .into()
}

#[proc_macro]
pub fn impl_core_get_set_timestep(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_pycore(&i).1;

    let t = PyOpt::new1(PyAlias::new_timestep());
    let get_doc = DocString::new_ivar(format!("The value of {TIMESTEP}"), t.clone());

    let getq = get_doc.into_impl_get(&i, "timestep", |_, _| quote!(self.0.timestep().copied()));

    let param = DocArg::new_param(
        "timestep",
        PyAlias::new_timestep(),
        "The timestep to set. Must be greater than zero.",
    );
    let set_doc = DocString::new_method(format!(
        "Set the {TIMESTEP} if time measurement is present."
    ))
    .arg(param)
    .returns(DocReturn::new(t.map_exc(|_| ())).desc(format!("Previous {TIMESTEP} if present.")));

    let set_ret = set_doc.ret_path();
    let set_fun_arg = set_doc.fun_args();

    let stub = set_doc.impl_method_stub(&i, "set_timestep");

    let setq = quote! {
        #stub

        #[pymethods]
        impl #i {
            #set_doc
            fn set_timestep(&mut self, #set_fun_arg) -> #set_ret {
                self.0.set_timestep(timestep)
            }
        }
    };
    quote!(#getq #setq).into()
}

// TODO there are many exceptions on these functions (and others like it) that
// are not documented. For instance, if the name is not found it should produce
// a keyerror.
#[proc_macro]
pub fn impl_core_set_temporal(input: TokenStream) -> TokenStream {
    let ident: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&ident).1;

    let make_doc = |has_timestep: bool, has_index: bool| {
        let name = DocArg::new_name_param("Name to set to temporal.", false);
        let index = DocArg::new_param("index", PyAlias::new_meas_index(), "Index to set.");
        let (i, p) = if has_index {
            ("index", index)
        } else {
            ("name", name)
        };
        let timestep = has_timestep.then_some(DocArg::new_param(
            "timestep",
            PyAlias::new_timestep(),
            format!("The value of {TIMESTEP} to use."),
        ));
        let allow_loss = DocArg::new_allow_loss_param(
            "Choose what happens if optical-specific metadata (detectors, \
             lasers, etc) are found.",
        );
        DocString::new_method(format!("Set the temporal measurement to a given {i}."))
            .args(once(p).chain(timestep).chain([allow_loss]))
            .returns(DocReturn::new(PyBool::default()).desc(format!(
                "{TRUE} if temporal measurement was set, which will \
                 happen for all cases except when the time measurement is \
                 already set to {index_or_name}.",
                index_or_name = code(i),
            )))
    };

    let wrap = |stub0, stub1, inner| {
        quote! {
            #stub0
            #stub1

            #[pymethods]
            impl #ident {
                #inner
            }
        }
        .into()
    };

    if version == Version::FCS2_0 {
        let name_doc = make_doc(false, false);
        let index_doc = make_doc(false, true);
        let name_fun_args = name_doc.fun_args();
        let index_fun_args = index_doc.fun_args();
        let stub0 = name_doc.impl_method_stub(&ident, "set_temporal");
        let stub1 = index_doc.impl_method_stub(&ident, "set_temporal_at");
        let s = quote! {
            #name_doc
            fn set_temporal(&mut self, #name_fun_args) -> PyResult<bool> {
                self.0.set_temporal(&name, (), allow_loss).py_resolve_commutative()
            }

            #index_doc
            fn set_temporal_at(&mut self, #index_fun_args) -> PyResult<bool> {
                self.0.set_temporal_at(index, (), allow_loss).py_resolve_commutative()
            }
        };
        wrap(stub0, stub1, s)
    } else {
        let name_doc = make_doc(true, false);
        let index_doc = make_doc(true, true);
        let name_fun_args = name_doc.fun_args();
        let index_fun_args = index_doc.fun_args();
        let stub0 = name_doc.impl_method_stub(&ident, "set_temporal");
        let stub1 = index_doc.impl_method_stub(&ident, "set_temporal_at");
        let s = quote! {
            #name_doc
            fn set_temporal(&mut self, #name_fun_args) -> PyResult<bool> {
                self.0
                    .set_temporal(&name, timestep, allow_loss)
                    .py_resolve_commutative()
            }

            #index_doc
            fn set_temporal_at(&mut self, #index_fun_args) -> PyResult<bool> {
                self.0
                    .set_temporal_at(index, timestep, allow_loss)
                    .py_resolve_commutative()
            }
        };
        wrap(stub0, stub1, s)
    }
}

#[proc_macro]
pub fn impl_core_unset_temporal(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let make_doc = |has_timestep: bool, has_allow_loss: bool| {
        let s = "Convert the temporal measurement to an optical measurement.";
        let p = has_allow_loss
            .then_some(DocArg::new_allow_loss_param(
                "Choose what happens if temporal measurement cannot be \
                 converted to optical without data loss.",
            ))
            .into_iter();
        let (rt, rd) = if has_timestep {
            (
                PyOpt::new1(PyAlias::new_timestep()).into(),
                format!("Value of {TIMESTEP} if time measurement was present."),
            )
        } else {
            (
                PyType::from(PyBool::default()),
                format!(
                    "{TRUE} if temporal measurement was present and converted, \
                     {FALSE} if there was not a temporal measurement."
                ),
            )
        };
        DocString::new_method(s)
            .args(p)
            .returns(DocReturn::new(rt).desc(rd))
    };

    let wrap = |stub, inner| {
        quote! {
            #stub

            #[pymethods]
            impl #i {
                #inner
            }
        }
        .into()
    };

    if version == Version::FCS2_0 {
        let doc = make_doc(false, false);
        let ret = doc.ret_path();
        let stub = doc.impl_method_stub(&i, "unset_temporal");
        let s = quote! {
            #doc
            fn unset_temporal(&mut self) -> #ret {
                self.0.unset_temporal().is_some()
            }
        };
        wrap(stub, s)
    } else if version < Version::FCS3_2 {
        let doc = make_doc(true, false);
        let ret = doc.ret_path();
        let stub = doc.impl_method_stub(&i, "unset_temporal");
        let s = quote! {
            #doc
            fn unset_temporal(&mut self) -> #ret {
                self.0.unset_temporal()
            }
        };
        wrap(stub, s)
    } else {
        let doc = make_doc(true, true);
        let ret = doc.ret_path();
        let stub = doc.impl_method_stub(&i, "unset_temporal");
        let s = quote! {
            #doc
            fn unset_temporal(&mut self, allow_loss: fireflow_types::config::AllowLoss) -> PyResult<#ret> {
                self.0.unset_temporal_lossy(allow_loss).py_resolve_non_commutative()
            }
        };
        wrap(stub, s)
    }
}

#[proc_macro]
pub fn impl_core_rename_temporal(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_pycore(&i).1;

    let exc =
        PyException::new_pyreflow(PyreflowError::Relational).desc("if name is already present");
    let doc = DocString::new_method("Rename temporal measurement if present.")
        .arg(DocArg::new_name_param("New name to assign.", false))
        .returns(
            DocReturn::new(PyOpt::new1(PyAlias::new_shortname()))
                .desc("Previous name if present.")
                .exc([exc]),
        );

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "rename_temporal");

    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn rename_temporal(&mut self, #fun_args) -> #ret_path {
                Ok(self.0.rename_temporal(name)?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_all_transforms_attr(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let linear = code("0,0");

    let exc = PyreflowError::Relational.fmt_ref();

    if version == Version::FCS2_0 {
        let s0 = format!(
            "Will be {UNIT} for linear scaling ({linear} in FCS encoding), \
             a 2-tuple for log scaling, or {NONE} if missing.",
        );
        let s1 = format!(
            "The temporal measurement must always be {UNIT}. \
             Setting it to another value will raise {exc}."
        );
        let doc = DocString::new_ivar(
            format!("The value for {PNE} for all measurements."),
            PyList::new1(PyOpt::new_scale2_0()),
        )
        .paras([s0, s1]);

        doc.into_impl_get_set(
            &i,
            "all_scales",
            true,
            |_, _| quote!(self.0.scales().collect()),
            |n, _| quote!(Ok(self.0.set_scales(#n)?)),
        )
    } else {
        let sum = format!("The value for {PNE} and/or {PNG} for all measurements.");
        let s0 = "Collectively these keywords correspond to scale transforms.";
        let s1 = format!(
            "If scaling is linear, return a float which corresponds to the \
             value of {PNG} when {PNE} is {linear}. If scaling is logarithmic, \
             return a pair of floats, corresponding to unset {PNG} and the \
             non-{linear} value of {PNE}."
        );
        let s2 = "The FCS standards disallow any other combinations.";
        let s3 = format!(
            "The temporal measurement will always be {unity}, corresponding \
             to an identity transform. Setting it to another value will \
             raise {exc}.",
            unity = code("1.0"),
        );
        let ss = [s0.into(), s1, s2.into(), s3];
        let doc = DocString::new_ivar(sum, PyList::new1(PyAlias::new_scale3_0())).paras(ss);

        doc.into_impl_get_set(
            &i,
            "all_scales",
            true,
            |_, _| quote!(self.0.scales().collect()),
            |n, _| quote!(Ok(self.0.set_scales(#n)?)),
        )
    }
    .into()
}

#[proc_macro]
pub fn impl_core_get_measurements(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let doc = DocString::new_ivar(
        "All measurements.",
        PyList::new1(PyUnion::new_measurement(version)),
    );

    doc.into_impl_get_set(
        &i,
        "measurements",
        true,
        |_, _| {
            quote! {
                // This might seem inefficient since we are cloning everything,
                // but if we want to map a python lambda function over the
                // measurements we would need to to do this anyways, so simply
                // returning a copied list doesn't lose anything and keeps this
                // API simpler.
                self.0
                    .measurements()
                    .iter()
                    .map(|e| {
                        type_families::BifunctorOnce::bimap_once(
                            e,
                            |t| t.value.clone(), |o| o.value.inner().clone()
                        )
                    })
                    .map(type_families::BifunctorOnce::bimap_into_once)
                    .collect()
            }
        },
        |n, _| {
            quote! {
                let ms = #n
                    .into_iter()
                    .map(type_families::BifunctorOnce::bimap_into_once)
                    .collect();
                Ok(self.0.set_measurements(ms)?)
            }
        },
    )
    .into()
}

#[proc_macro]
pub fn impl_core_get_temporal(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let doc = DocString::new_ivar(
        "The temporal measurement if it exists.",
        PyOpt::new1(
            PyTuple::new1(PyAlias::new_meas_index())
                .add(PyAlias::new_shortname())
                .add(PyClass::new_temporal(version)),
        ),
    )
    .ret_desc(format!("Index, name, and measurement or {NONE}."));

    doc.into_impl_get(&i, "temporal", |_, _| {
        quote! {
            self.0
                .temporal()
                .map(|t| (t.index, t.key.clone(), t.value.clone().into()))
        }
    })
    .into()
}

#[proc_macro]
pub fn impl_core_get_measurement(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let exc = PyException::new_index().desc(format!("If {index} not found", index = arg("index")));
    let doc = DocString::new_method("Return measurement at index.")
        .arg(DocArg::new_index_param("Index to retrieve."))
        .returns(DocReturn::new(PyUnion::new_measurement(version)).exc([exc]));

    let fun_args = doc.fun_args();
    let ret = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "measurement_at");

    quote! {
        #stub
        #[pymethods]
        impl #i {
            #doc
            fn measurement_at(&self, #fun_args) -> #ret {
                use type_families::{BifunctorOnce as _};
                let m = self.0.measurements().get(index)?;
                Ok(m.bimap_once(|x| x.1.clone(), |x| x.1.inner().clone()).bimap_into_once())
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_get_named_measurement(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&i).1;

    let exc = PyException::new_key().desc(format!("If {name} not found", name = arg("name")));
    let doc = DocString::new_method("Return measurement with name.")
        .arg(DocArg::new_name_param("Name to retrieve.", false))
        .returns(DocReturn::new(PyUnion::new_measurement(version)).exc([exc]));

    let fun_args = doc.fun_args();
    let ret = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "measurement_named");
    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn measurement_named(&self, #fun_args) -> #ret {
                use type_families::{BifunctorOnce as _};
                let (_, m) = self.0.measurements().get_name(&name)?;
                Ok(m.bimap_once(|x| x.clone(), |x| x.inner().clone()).bimap_into_once())
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_set_named_measurements(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let (is_dataset, version) = split_ident_version_pycore(&i);

    let s = if is_dataset {
        "data schema and dataframe"
    } else {
        "data schema"
    };
    let ps = [format!(
        "Length of {measurements} must match number of columns in existing {s}.",
        measurements = arg(MEASUREMENTS),
    )];
    let doc = DocString::new_method("Set all measurements at once.")
        .paras(ps)
        .arg(DocArg::new_set_meas_param(version))
        .arg(DocArg::new_allow_shared_names_param())
        .arg(DocArg::new_skip_index_check_param());

    let fun_args = doc.fun_args();

    let stub = doc.impl_method_stub(&i, "set_named_measurements");

    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn set_named_measurements(&mut self, #fun_args) -> PyResult<()> {
                let ret = self.0
                    .set_named_measurements(
                        measurements.into(),
                        allow_shared_names,
                        skip_index_check,
                    )?;
                Ok(ret)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_push_measurement(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let (is_dataset, version) = split_ident_version_pycore(&i);

    let rng = DocArg::new_any_range_param(version);

    let push_meas_doc = |is_optical: bool, hasdata: bool| {
        let (meas_type, what) = if is_optical {
            (PyClass::new_optical(version), "optical")
        } else {
            (PyClass::new_temporal(version), "temporal")
        };
        let param_meas = DocArg::new_param("meas", meas_type, "The measurement to push.");
        let col_param = hasdata.then_some(DocArg::new_col_param());
        let scale_param = is_optical.then(|| DocArg::new_scale_param(version));
        let summary = format!("Push {what} measurement to end of measurement vector.");
        let optional = version < Version::FCS3_1 && is_optical;
        DocString::new_method(summary)
            .arg(DocArg::new_name_param("Name of new measurement.", optional))
            .arg(param_meas)
            .arg(rng.clone())
            .args(col_param)
            // this must be last since it has a default
            .args(scale_param)
    };

    let opt_doc = push_meas_doc(true, is_dataset);
    let tmp_doc = push_meas_doc(false, is_dataset);

    let opt_fun_args = opt_doc.fun_args();
    let tmp_fun_args = tmp_doc.fun_args();

    let range_series_method = match version {
        Version::FCS2_0 | Version::FCS3_0 => quote!(col.with_range(range)),
        Version::FCS3_1 => quote!(col.with_bitmask_range(range)?),
        Version::FCS3_2 => quote!(col.with_mixed_range(range)?),
    };

    let wrap = |stub0, stub1, inner_q| {
        quote! {
            #stub0
            #stub1

            #[pymethods]
            impl #i {
                #inner_q
            }
        }
        .into()
    };

    if is_dataset {
        let stub0 = opt_doc.impl_method_stub(&i, "push_optical");
        let stub1 = tmp_doc.impl_method_stub(&i, "push_temporal");
        let s = quote! {
            #opt_doc
            fn push_optical(&mut self, #opt_fun_args) -> PyResult<()> {
                let rng_col = #range_series_method;
                let _ = self.0.push_optical(name.into(), meas.into(), scale, rng_col)?;
                Ok(())
            }

            #tmp_doc
            fn push_temporal(&mut self, #tmp_fun_args) -> PyResult<()> {
                let rng_col = #range_series_method;
                self.0.push_temporal(name.into(), meas.into(), rng_col)?;
                Ok(())
            }
        };
        wrap(stub0, stub1, s)
    } else {
        let stub0 = opt_doc.impl_method_stub(&i, "push_optical");
        let stub1 = tmp_doc.impl_method_stub(&i, "push_temporal");
        let s = quote! {
            #opt_doc
            fn push_optical(&mut self, #opt_fun_args) -> PyResult<()> {
                let _ = self.0.push_optical(name.into(), meas.into(), scale, range)?;
                Ok(())
            }

            #tmp_doc
            fn push_temporal(&mut self, #tmp_fun_args) -> PyResult<()> {
                self.0.push_temporal(name.into(), meas.into(), range)?;
                Ok(())
            }
        };
        wrap(stub0, stub1, s)
    }
}

#[proc_macro]
pub fn impl_core_remove_measurement(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let (is_dataset, version) = split_ident_version_pycore(&i);

    let meas = PyUnion::new_measurement(version);
    let rng = PyAlias::new_full_range();
    let int_widths = PyOpt::new1(PyAlias::new_arg_bytes());
    let col_type = PyOpt::new1(PyAlias::new_column_type());

    let make_ret = |is_index: bool| {
        // NOTE this is not a typo, these are supposed to be flipped
        let name_or_index = if is_index {
            PyType::new_versioned_shortname(version)
        } else {
            PyAlias::new_meas_index().into()
        };
        let pre_ret = if is_dataset {
            PyTuple::new1(name_or_index)
                .add(meas.clone())
                .add(PyClass::new_series())
                .add(rng.clone())
        } else {
            PyTuple::new1(name_or_index)
                .add(meas.clone())
                .add(rng.clone())
        };
        let scale3 = PyOpt::new1(PyAlias::new_scale3_0());
        let ret = match version {
            Version::FCS2_0 => pre_ret.add(PyOpt::new_scale2_0()),
            Version::FCS3_0 => pre_ret.add(scale3),
            Version::FCS3_1 => pre_ret.add(scale3).add(int_widths.clone()),
            Version::FCS3_2 => pre_ret.add(scale3).add(col_type.clone()),
        };

        let (which, argname) = if is_index {
            ("Index", "index")
        } else {
            ("Name", "name")
        };
        let exc = PyException::new_index().desc(format!(
            "If {index_or_name} not found",
            index_or_name = arg(argname)
        ));
        let desc = if is_dataset {
            format!("{which}, measurement object, data, and range.")
        } else {
            format!("{which}, measurement object, and range.")
        };
        DocReturn::new(ret).desc(desc).exc([exc])
    };

    let by_name_doc = DocString::new_method("Remove a measurement with a given name.")
        .arg(DocArg::new_name_param("Name to remove.", false))
        .returns(make_ret(false));

    let by_index_doc = DocString::new_method("Remove a measurement with a given index.")
        .arg(DocArg::new_index_param("Index to remove."))
        .returns(make_ret(true));

    let stub0 = by_name_doc.impl_method_stub(&i, "remove_measurement_by_name");
    let stub1 = by_index_doc.impl_method_stub(&i, "remove_measurement_by_index");

    let name_arg = by_name_doc.fun_args();
    let index_arg = by_index_doc.fun_args();

    let name_ret = by_name_doc.ret_path();
    let index_ret = by_index_doc.ret_path();

    // split the range into FullRange (either float or int) and its type if it
    // exists. This will minimize "surprises" when data schemas are
    // auto-normalized after removing a column. If going from a complex to
    // simple layout, the first removal will have a type and subsequent won't.
    // Rather than return unions in python with or without the type, split the
    // type out and return as a separate arg wrapped in None. User can ignore if
    // desired (which will be most of the type probably).
    //
    // This only applies to 3.1 and 3.2
    let index_body = if is_dataset {
        match version {
            Version::FCS2_0 | Version::FCS3_0 => quote! {
                use type_families::{BifunctorOnce as _};
                let (n, e, c, r, s) = self.0.py_remove_measurement_by_index(index)?;
                Ok((n, e.bimap_into_once(), c.into(), r, s))
            },
            _ => quote! {
                use type_families::{BifunctorOnce as _};
                let (n, e, c, r, s, t) = self.0.py_remove_measurement_by_index_typed(index)?;
                Ok((n, e.bimap_into_once(), c.into(), r, s, t))
            },
        }
    } else {
        match version {
            Version::FCS2_0 | Version::FCS3_0 => quote! {
                use type_families::{BifunctorOnce as _};
                let (n, e, r, s) = self.0.py_remove_measurement_by_index(index)?;
                Ok((n, e.bimap_into_once(), r, s))
            },
            _ => quote! {
                use type_families::{BifunctorOnce as _};
                let (n, e, r, s, t) = self.0.py_remove_measurement_by_index_typed(index)?;
                Ok((n, e.bimap_into_once(), r, s, t))
            },
        }
    };

    let name_body = if is_dataset {
        match version {
            Version::FCS2_0 | Version::FCS3_0 => quote! {
                use type_families::{BifunctorOnce as _};
                let (i, e, c, r, s) = self.0.py_remove_measurement_by_name(&name)?;
                Ok((i, e.bimap_into_once(), c.into(), r, s))
            },
            _ => quote! {
                use type_families::{BifunctorOnce as _};
                let (i, e, c, r, s, t) = self.0.py_remove_measurement_by_name_typed(&name)?;
                Ok((i, e.bimap_into_once(), c.into(), r, s, t))
            },
        }
    } else {
        match version {
            Version::FCS2_0 | Version::FCS3_0 => quote! {
                use type_families::{BifunctorOnce as _};
                let (i, e, r, s) = self.0.py_remove_measurement_by_name(&name)?;
                Ok((i, e.bimap_into_once(), r, s))
            },
            _ => quote! {
                use type_families::{BifunctorOnce as _};
                let (i, e, r, s, t) = self.0.py_remove_measurement_by_name_typed(&name)?;
                Ok((i, e.bimap_into_once(), r, s, t))
            },
        }
    };

    quote! {
        #stub0
        #stub1

        #[pymethods]
        impl #i {
            #by_name_doc
            fn remove_measurement_by_name(
                &mut self,
                #name_arg
            ) -> #name_ret {
                #name_body
            }

            #by_index_doc
            fn remove_measurement_by_index(
                &mut self,
                #index_arg
            ) -> #index_ret {
                #index_body
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_insert_measurement(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let (is_dataset, version) = split_ident_version_pycore(&i);

    let rng = DocArg::new_any_range_param(version);

    let insert_meas_doc = |is_optical: bool, hasdata: bool| {
        let (meas_type, what) = if is_optical {
            (PyClass::new_optical(version), "optical")
        } else {
            (PyClass::new_temporal(version), "temporal")
        };
        let param_meas = DocArg::new_param("meas", meas_type, "The measurement to insert.");
        let col_param = hasdata.then(DocArg::new_col_param);
        let scale_param = is_optical.then(|| DocArg::new_scale_param(version));
        let summary = format!("Insert {what} measurement at position in measurement vector.");
        let optional = version < Version::FCS3_1 && is_optical;
        DocString::new_method(summary)
            .arg(DocArg::new_index_param(
                "Position at which to insert new measurement.",
            ))
            .arg(DocArg::new_name_param("Name of new measurement.", optional))
            .arg(param_meas)
            .arg(rng.clone())
            .args(col_param)
            // this must be last since it has a default
            .args(scale_param)
    };

    let opt_doc = insert_meas_doc(true, is_dataset);
    let tmp_doc = insert_meas_doc(false, is_dataset);

    let opt_fun_args = opt_doc.fun_args();
    let tmp_fun_args = tmp_doc.fun_args();

    let range_series_method = match version {
        Version::FCS2_0 | Version::FCS3_0 => quote!(col.with_range(range)),
        Version::FCS3_1 => quote!(col.with_bitmask_range(range)?),
        Version::FCS3_2 => quote!(col.with_mixed_range(range)?),
    };
    let stub0 = opt_doc.impl_method_stub(&i, "insert_optical");
    let stub1 = tmp_doc.impl_method_stub(&i, "insert_temporal");

    let inner_q = if is_dataset {
        quote! {
            #opt_doc
            fn insert_optical(
                &mut self,
                #opt_fun_args
            ) -> PyResult<()> {
                let rng_col = #range_series_method;
                let _ = self.0.insert_optical(index.into(), name.into(), meas.into(), scale, rng_col)?;
                Ok(())
            }

            #tmp_doc
            fn insert_temporal(
                &mut self,
                #tmp_fun_args
            ) -> PyResult<()> {
                let rng_col = #range_series_method;
                self.0.insert_temporal(index.into(), name.into(), meas.into(), rng_col)?;
                Ok(())
            }
        }
    } else {
        quote! {
            #opt_doc
            fn insert_optical(
                &mut self,
                #opt_fun_args
            ) -> PyResult<()> {
                let _ = self.0.insert_optical(index.into(), name.into(), meas.into(), scale, range)?;
                Ok(())
            }

            #tmp_doc
            fn insert_temporal(
                &mut self,
                #tmp_fun_args
            ) -> PyResult<()> {
                self.0.insert_temporal(index.into(), name.into(), meas.into(), range)?;
                Ok(())
            }
        }
    };

    quote! {
        #stub0
        #stub1

        #[pymethods]
        impl #i {
            #inner_q
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_replace_optical(input: TokenStream) -> TokenStream {
    let ident: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&ident).1;

    let make_replace_doc = |is_index: bool| {
        let (i_param, m, e) = if is_index {
            (
                DocArg::new_index_param("Index to replace."),
                "measurement at index",
                PyException::new_index(),
            )
        } else {
            (
                DocArg::new_name_param("Name to replace.", false),
                "named measurement",
                PyException::new_key(),
            )
        };
        let i = arg(&i_param.argname);
        let meas_desc = format!("Optical measurement to replace measurement at {i}.");
        let exc_desc = format!("If {i} does not exist.");
        let exc = e.desc(exc_desc);
        let ret = PyUnion::new_measurement_with_scale(version);
        DocString::new_method(format!("Replace {m} with given optical measurement."))
            .arg(i_param)
            .arg(DocArg::new_param(
                "meas",
                PyClass::new_optical(version),
                meas_desc,
            ))
            .returns(
                DocReturn::new(ret)
                    .desc("Replaced measurement object.")
                    .exc([exc]),
            )
    };

    let replace_at_doc = make_replace_doc(true);
    let replace_named_doc = make_replace_doc(false);

    let stub0 = replace_at_doc.impl_method_stub(&ident, "replace_optical_at");
    let stub1 = replace_named_doc.impl_method_stub(&ident, "replace_optical_named");

    let index_fun_args = replace_at_doc.fun_args();
    let name_fun_args = replace_named_doc.fun_args();

    let index_ret = replace_at_doc.ret_path();
    let named_ret = replace_named_doc.ret_path();

    quote! {
        #stub0
        #stub1

        #[pymethods]
        impl #ident {
            #replace_at_doc
            fn replace_optical_at(&mut self, #index_fun_args) -> #index_ret {
                use type_families::{BifunctorOnce as _};
                let ret = self.0.replace_optical_at(index, meas.into())?;
                Ok(ret.bimap_once(Into::into, |(o, s)| (o.into(), s)))
            }

            #replace_named_doc
            fn replace_optical_named(&mut self, #name_fun_args) -> #named_ret {
                use type_families::{BifunctorOnce as _};
                let ret = self.0.replace_optical_named(&name, meas.into())?;
                Ok(ret.bimap_once(Into::into, |(o, s)| (o.into(), s)))
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_replace_temporal(input: TokenStream) -> TokenStream {
    let ident: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_pycore(&ident).1;

    // the temporal replacement functions for 3.2 are different because they
    // can fail if $PnTYPE is set
    let (replace_tmp_at_body, replace_tmp_named_body, allow_loss) = if version == Version::FCS3_2 {
        let allow_loss_param = DocArg::new_allow_loss_param(
            "Choose what happens if conversion from temporal measurement to \
             optical measurement is necessary and data loss will occur.",
        );
        let go =
            |fun, x| quote!(self.0.#fun(#x, meas.into(), allow_loss).py_resolve_non_commutative()?);
        (
            go(quote! {replace_temporal_at_lossy}, quote! {index}),
            go(quote! {replace_temporal_named_lossy}, quote! {&name}),
            Some(allow_loss_param),
        )
    } else {
        (
            quote! {self.0.replace_temporal_at(index, meas.into())?},
            quote! {self.0.replace_temporal_named(&name, meas.into())?},
            None,
        )
    };

    let make_replace_doc = |is_index: bool| {
        let (i_param, m, e) = if is_index {
            (
                DocArg::new_index_param("Index to replace."),
                "measurement at index",
                PyException::new_index(),
            )
        } else {
            (
                DocArg::new_name_param("Name to replace.", false),
                "named measurement",
                PyException::new_key(),
            )
        };
        let i = arg(&i_param.argname);
        let meas_desc = format!("Temporal measurement to replace measurement at {i}.");
        let exc0 = e.desc(format!("If {i} does not exist"));
        let exc1 = PyException::new_pyreflow(PyreflowError::Relational)
            .desc("If a temporal measurement already exists at a different position");
        let xs = [exc0, exc1];
        let ret = PyUnion::new_measurement_with_scale(version);
        let meas = DocArg::new_param("meas", PyClass::new_temporal(version), meas_desc);
        let dret = DocReturn::new(ret)
            .desc("Replaced measurement object.")
            .exc(xs);
        DocString::new_method(format!("Replace {m} with given temporal measurement."))
            .arg(i_param)
            .arg(meas)
            .args(allow_loss.clone())
            .returns(dret)
    };

    let replace_at_doc = make_replace_doc(true);
    let replace_named_doc = make_replace_doc(false);

    let index_fun_args = replace_at_doc.fun_args();
    let name_fun_args = replace_named_doc.fun_args();

    let index_ret = replace_at_doc.ret_path();
    let named_ret = replace_named_doc.ret_path();

    let stub0 = replace_at_doc.impl_method_stub(&ident, "replace_temporal_at");
    let stub1 = replace_named_doc.impl_method_stub(&ident, "replace_temporal_named");

    quote! {
        #stub0
        #stub1

        #[pymethods]
        impl #ident {
            #replace_at_doc
            fn replace_temporal_at(
                &mut self,
                #index_fun_args
            ) -> #index_ret {
                use type_families::{BifunctorOnce as _};
                let ret = #replace_tmp_at_body;
                Ok(ret.bimap_once(Into::into, |(o, s)| (o.into(), s)))
            }

            #replace_named_doc
            fn replace_temporal_named(
                &mut self,
                #name_fun_args
            ) -> #named_ret {
                use type_families::{BifunctorOnce as _};
                let ret = #replace_tmp_named_body;
                Ok(ret.bimap_once(Into::into, |(o, s)| (o.into(), s)))
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coretext_from_kws(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let ident = path.segments.last().unwrap().ident.clone();
    let version = split_ident_version_checked("CoreTEXT", &ident);
    let pyname = format_ident!("Py{ident}");

    let core_conf = config_path("NewCoreTEXTConfig");

    let v = Some(version);
    let (std_conf, std_args, std_recs, _) = DocArgParam::new_read_std_config_params(v, true);
    let (layout_conf, layout_args, layout_recs, _) =
        DocArgParam::new_read_data_schema_config_params(v);
    let (shared_conf, shared_args, shared_recs, _) = DocArgParam::new_shared_config_params();

    let other_kws = if version == Version::FCS2_0 {
        TOT
    } else {
        formatcp!(
            "{TOT}, {}, {}, {}, {}, or {TIMESTEP} (if time measurement not included)",
            fcs_kw!("$BEGINDATA"),
            fcs_kw!("$ENDDATA"),
            fcs_kw!("$BEGINANALYSIS"),
            fcs_kw!("$ENDANALYSIS")
        )
    };
    let no_kws =
        format!("Must not contain any {PN_ANY} keywords not indexed by {PAR} or {other_kws}.");

    let std_param = DocArg::new_param(
        "std",
        PyAlias::new_std_keywords(),
        format!("Standard keywords. {no_kws}"),
    );

    let pnonstd_param = DocArg::new_param(
        "pnonstd",
        PyAlias::new_pnonstd_keywords(),
        "Pseudo-non-Standard keywords.",
    );

    let nonstd_param = DocArg::new_param(
        "nonstd",
        PyAlias::new_nonstd_keywords(),
        "Non-Standard keywords.",
    );

    let exc0 = PyException::new_parse_keyval();
    let exc1 = PyException::new_pyreflow(PyreflowError::Relational)
        .desc("If keywords that are referenced by other keywords do not exist");
    let exc2 = PyException::new_extra();

    let xs = [exc0, exc1, exc2];

    let doc = DocString::new_fun("Make new instance from keywords.")
        .args([std_param, pnonstd_param, nonstd_param])
        .args(std_args)
        .args(layout_args)
        .args(shared_args)
        .returns(
            DocReturn::new(
                [
                    PyClass::new_coretext(version),
                    PyClass::new_py(["api"], "StdTEXTDiagnostics"),
                ]
                .into_iter()
                .collect::<PyTuple<_>>(),
            )
            .exc(xs),
        );

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_classmethod_stub(&pyname, "from_kws");

    quote! {
        #stub

        #[pymethods]
        impl #pyname {
            #[classmethod]
            #doc
            fn from_kws(_: &Bound<'_, pyo3::types::PyType>, #fun_args) -> #ret_path {
                #[allow(clippy::needless_update)]
                let standard = #std_conf {
                    #(#std_recs,)*
                    ..#std_conf::default()
                };
                #[allow(clippy::needless_update)]
                let layout = #layout_conf {
                    #(#layout_recs,)*
                    ..#layout_conf::default()
                };
                let shared = #shared_conf { #(#shared_recs),* };
                let conf = #core_conf { standard, layout, shared };
                let (core, uncore) =
                    #path::new_from_keywords(&std, pnonstd, nonstd, &conf).py_resolve_commutative()?;
                Ok((core.into(), uncore.into()))
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coredataset_from_kws(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let ident = path.segments.last().unwrap().ident.clone();
    let version = split_ident_version_checked("CoreDataset", &ident);
    let pyname = format_ident!("Py{ident}");

    let core_conf = config_path("NewCoreDatasetConfig");

    let v = Some(version);
    let (offset_conf, offset_args, offset_recs, _) = DocArgParam::new_read_offset_config_params(v);
    let (std_conf, std_args, std_recs, _) = DocArgParam::new_read_std_config_params(v, true);
    let (layout_conf, layout_args, layout_recs, _) =
        DocArgParam::new_read_data_schema_config_params(v);
    let (data_conf, data_args, data_recs, _) = DocArgParam::new_read_dataset_config_params(v);
    let (shared_conf, shared_args, shared_recs, _) = DocArgParam::new_shared_config_params();

    let config_args: Vec<_> = offset_args
        .into_iter()
        .chain(std_args)
        .chain(layout_args)
        .chain(data_args)
        .chain(shared_args)
        .collect();

    let path_param = DocArg::new_path_param(true);
    let header_param = DocArg::new_header_and_supp_param();
    let std_param = DocArg::new_param("std", PyAlias::new_std_keywords(), "Standard keywords.");
    let pnonstd_param = DocArg::new_param(
        "pnonstd",
        PyAlias::new_pnonstd_keywords(),
        "Pseudo-non-Standard keywords.",
    );
    let nonstd_param = DocArg::new_param(
        "nonstd",
        PyAlias::new_nonstd_keywords(),
        "Non-Standard keywords.",
    );
    let scan_param = DocArg::new_scan_param();
    let mmap_param = DocArg::new_mmap_param();

    let exc0 = PyException::new_parse_keyval();
    let exc1 = PyException::new_pyreflow(PyreflowError::Relational).desc(format!(
        "If keywords are incompatible with indicated data schema for {DATA} or \
         if keywords that are referenced by other keywords do not exist",
    ));
    let exc2 = PyException::new_event_data();
    let exc3 = PyException::new_extra();

    let xs = [exc0, exc1, exc2, exc3];

    let doc = DocString::new_fun("Make new instance from keywords.")
        .arg(path_param)
        .arg(header_param)
        .arg(std_param)
        .arg(pnonstd_param)
        .arg(nonstd_param)
        .args(config_args)
        .arg(scan_param)
        .arg(mmap_param)
        .returns(
            DocReturn::new(
                [
                    PyClass::new_coredataset(version),
                    PyClass::new_py(["api"], "NewStdDatasetFromKwsOutput"),
                ]
                .into_iter()
                .collect::<PyTuple<_>>(),
            )
            .exc(xs),
        );

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_classmethod_stub(&pyname, "from_kws");
    quote! {
        #stub

        #[pymethods]
        impl #pyname {
            #[classmethod]
            #doc
            fn from_kws(_: &Bound<'_, pyo3::types::PyType>, #fun_args) -> #ret_path {
                #[allow(clippy::needless_update)]
                let offset = #offset_conf {
                    #(#offset_recs,)*
                    ..#offset_conf::default()
                };
                #[allow(clippy::needless_update)]
                let standard = #std_conf {
                    #(#std_recs,)*
                    ..#std_conf::default()
                };
                #[allow(clippy::needless_update)]
                let layout = #layout_conf {
                    #(#layout_recs,)*
                    ..#layout_conf::default()
                };
                #[allow(clippy::needless_update)]
                let data = #data_conf {
                    #(#data_recs,)*
                    ..#data_conf::default()
                };
                #[allow(clippy::needless_update)]
                let shared = #shared_conf {
                    #(#shared_recs,)*
                    ..#shared_conf::default()
                };
                let conf = #core_conf { offset, standard, layout, data, shared };
                let (core, uncore) = #path::new_from_keywords(
                    &path,
                    header.into(),
                    &std,
                    pnonstd,
                    nonstd,
                    scan,
                    mmap,
                    &conf
                ).py_resolve_commutative()?;
                Ok((core.into(), uncore.into()))
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coretext_write_multi(input: TokenStream) -> TokenStream {
    let path = parse_macro_input!(input as Path);
    let ident = path.segments.last().unwrap().ident.clone();
    let version = split_ident_version_checked("CoreTEXT", &ident);
    let pyname = format_ident!("Py{ident}");

    let path_arg = DocArg::new_path_param(false);
    let cores_arg = DocArg::new_param(
        "datasets",
        PyList::new1(PyClass::new_coretext(version)),
        "datasets to write",
    );

    let (conf, args, recs) = DocArgParam::new_write_text_config_params();

    let exc0 = PyException::new_segment_overflow(Some(version));
    let exc1 = PyException::new_other_overflow();

    let xs = [exc0, exc1];

    let ret = DocReturn::new(PyOpt::new1(PyInt::new_nextdata()))
        .desc(format!(
            "the value of {NEXTDATA} as written in the last dataset"
        ))
        .exc(xs);

    let doc = DocString::new_fun(format!(
        "Write {HEADER} and {TEXT} from multiple objects to path."
    ))
    .arg(path_arg)
    .arg(cores_arg)
    .args(args)
    .returns(ret);

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_classmethod_stub(&pyname, "write_texts");

    quote! {
        #stub

        #[pymethods]
        impl #pyname {
            #[classmethod]
            #doc
            fn write_texts(_: &Bound<'_, pyo3::types::PyType>, #fun_args) -> #ret_path {
                let conf = #conf { #(#recs),* };
                let cs = type_families::Functor::fmap(datasets, |c| c.0);
                Ok(#path::write_texts(&path, &cs[..], &conf)?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coretext_unset_measurements(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_checked("PyCoreTEXT", &i);
    let s = "Remove measurements and clear data.";
    let p0 = format!(
        "This is equivalent to deleting all {PN_ANY} keywords and setting \
         {PAR} to {zero}. Keywords which reference any {PNN} must not be set.",
        zero = code(0_u8)
    );

    // TODO document this exception somehow, which for now is impossible unless
    // a return type is used, but this is nonsense since this function returns
    // nothing (the best I can do now is return '()' which will show up in the
    // docs as 'tuple[()]' which is confusing).
    // let exc = PyException::new_existing();
    let doc = DocString::new_method(s).paras([p0]);

    let stub = doc.impl_method_stub(&i, "unset_measurements");
    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn unset_measurements(&mut self) -> PyResult<()> {
                Ok(self.0.unset_measurements()?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coredataset_unset_data(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_checked("PyCoreDataset", &i);

    let p0 = format!(
        "This is equivalent to deleting all {PN_ANY} keywords, setting \
         {PAR} to {zero}, and setting *DATA* to an empty dataframe. \
         Keywords which reference any {PNN} must not be set.",
        zero = code(0_u8)
    );

    // let exc = PyException::new_existing();
    let doc = DocString::new_method("Remove all measurements and their data.").para(p0);

    let stub = doc.impl_method_stub(&i, "unset_data");
    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn unset_data(&mut self) -> PyResult<()> {
                Ok(self.0.unset_data()?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coredataset_check_ranges(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let _ = split_ident_version_checked("PyCoreDataset", &i);

    let check_param = DocArg::new_over_bitmask_action();
    let action_param = DocArg::new_over_range_action();

    let exc = PyException::new_data_loss();

    let ret = DocReturn::new(PyList::new1(PyOpt::new1(RsInt::Usize)))
        .exc([exc])
        .desc(format!(
            "The columns that were overrange. List indices \
             correspond to columns. {NONE} is returned is not truncated. \
             Index of first overrange row is returned."
        ));

    let doc =
        DocString::new_method("Coerce all values in DATA to fit within types specified in layout.")
            .para("This will always create a new copy of DATA in-place.")
            .arg(check_param)
            .arg(action_param)
            .returns(ret);

    let fun_arg = doc.fun_args();
    let inner_arg = doc.idents();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "check_ranges");

    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn check_ranges(&mut self, #fun_arg) -> #ret_path {
                self.0.check_ranges(#inner_arg).py_resolve_commutative()
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_core_set_measurements_and_data_schema(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let (is_dataset, version) = split_ident_version_pycore(&i);

    let data_schema = DocArg::new_data_schema_ivar(version);
    let measurements = DocArg::new_measurements_param(version);

    let param_type_set_data_schema =
        DocArg::new_param("data_schema", data_schema.pytype, "The new data schema.");

    let s = if is_dataset {
        " and both must match number of columns in existing dataframe"
    } else {
        ""
    };
    let length_para = format!(
        "Length of {measurements_arg} must match number of columns in {data_schema_arg} {s}.",
        measurements_arg = arg(&measurements.argname),
        data_schema_arg = arg(&data_schema.argname)
    );

    let named_doc = DocString::new_method("Set all measurements, names, and data schema at once.")
        .para(length_para.clone())
        .arg(DocArg::new_set_meas_param(version))
        .arg(param_type_set_data_schema.clone())
        .arg(DocArg::new_allow_shared_names_param())
        .arg(DocArg::new_skip_index_check_param());

    let unnamed_doc = DocString::new_method("Set all measurements and data schema at once.")
        .para(length_para)
        .arg(measurements)
        .arg(param_type_set_data_schema);

    let named_fun_args = named_doc.fun_args();
    let unnamed_fun_args = unnamed_doc.fun_args();

    let stub0 = named_doc.impl_method_stub(&i, "set_named_measurements_and_data_schema");
    let stub1 = unnamed_doc.impl_method_stub(&i, "set_measurements_and_data_schema");

    quote! {
        #stub0
        #stub1

        #[pymethods]
        impl #i {
            #named_doc
            fn set_named_measurements_and_data_schema(&mut self, #named_fun_args) -> PyResult<()> {
                let ret = self.0
                    .set_named_measurements_and_data_schema(
                        measurements.into(),
                        data_schema.into(),
                        allow_shared_names,
                        skip_index_check,
                    )?;
                Ok(ret)
            }

            #unnamed_doc
            fn set_measurements_and_data_schema(&mut self, #unnamed_fun_args) -> PyResult<()> {
                let ms = measurements
                    .into_iter()
                    .map(type_families::BifunctorOnce::bimap_into_once)
                    .collect();
                let ret = self.0.set_measurements_and_data_schema(ms, data_schema.into())?;
                Ok(ret)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coredataset_set_named_measurements_and_data(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_checked("PyCoreDataset", &i);

    let measurements = DocArg::new_measurements_param(version);

    let param_type_set_df =
        DocArg::new_param("data", PyClass::new_dataframe(false), "The new data.");

    let len_para = format!(
        "Length of {measurements_arg} must match number of columns in {data_arg}.",
        measurements_arg = arg(&measurements.argname),
        data_arg = arg(&param_type_set_df.argname)
    );

    let named_doc = DocString::new_method("Set measurements, names, and data at once.")
        .para(len_para.clone())
        .arg(DocArg::new_set_meas_param(version))
        .arg(param_type_set_df.clone())
        .arg(DocArg::new_allow_shared_names_param())
        .arg(DocArg::new_skip_index_check_param());

    let unnamed_doc = DocString::new_method("Set measurements and data at once.")
        .para(len_para)
        .arg(measurements)
        .arg(param_type_set_df);

    let named_fun_args = named_doc.fun_args();
    let unnamed_fun_args = unnamed_doc.fun_args();

    let stub0 = named_doc.impl_method_stub(&i, "set_named_measurements_and_data");
    let stub1 = unnamed_doc.impl_method_stub(&i, "set_measurements_and_data");

    quote! {
        #stub0
        #stub1

        #[pymethods]
        impl #i {
            #named_doc
            fn set_named_measurements_and_data(&mut self, #named_fun_args) -> PyResult<()> {
                let ret = self.0
                    .set_named_measurements_and_data(
                        measurements.into(),
                        data.into(),
                        allow_shared_names,
                        skip_index_check,
                    )?;
                Ok(ret)
            }

            #unnamed_doc
            fn set_measurements_and_data(&mut self, #unnamed_fun_args) -> PyResult<()> {
                let ms = measurements
                    .into_iter()
                    .map(type_families::BifunctorOnce::bimap_into_once)
                    .collect();
                Ok(self.0.set_measurements_and_data(ms, data.into())?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coredataset_set_measurements_data_schema_and_data(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_checked("PyCoreDataset", &i);

    let measurements = DocArg::new_measurements_param(version);
    let data_schema = DocArg::new_data_schema_ivar(version);

    let param_type_set_data_schema =
        DocArg::new_param("data_schema", data_schema.pytype, "The new data schema.");

    let param_type_set_df =
        DocArg::new_param("data", PyClass::new_dataframe(false), "The new data.");

    let len_para = format!(
        "Length of {measurements_arg} and {data_schema_arg} must match number of columns in {data_arg}.",
        measurements_arg = arg(&measurements.argname),
        data_schema_arg = arg(&data_schema.argname),
        data_arg = arg(&param_type_set_df.argname),
    );

    let doc = DocString::new_method("Set measurements, data schema, and data at once.")
        .para(len_para)
        .arg(measurements)
        .arg(param_type_set_data_schema)
        .arg(param_type_set_df);

    let fun_args = doc.fun_args();

    let stub = doc.impl_method_stub(&i, "set_measurements_data_schema_and_data");

    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn set_measurements_data_schema_and_data(&mut self, #fun_args) -> PyResult<()> {
                let ms = measurements
                    .into_iter()
                    .map(type_families::BifunctorOnce::bimap_into_once)
                    .collect();
                Ok(self.0.set_measurements_data_schema_and_data(ms, &data_schema.into(), data.into())?)
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coretext_to_dataset(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_checked("PyCoreTEXT", &i);

    let doc = DocString::new_method("Convert to a dataset object.")
        .para(format!(
            "This will fully represent an FCS file, as opposed to \
             just representing {HEADER} and {TEXT}."
        ))
        .arg(DocArg::new_data_param(false))
        .arg(DocArg::new_analysis_param(true))
        .arg(DocArg::new_others_param(true))
        .returns(DocReturn::new(PyClass::new_coredataset(version)));

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "to_dataset");

    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn to_dataset(&self, #fun_args) -> PyResult<#ret_path> {
                let ret = self.0.clone().into_coredataset(data.into(), analysis, others)?;
                Ok(ret.into())
            }
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_coredataset_to_text(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let version = split_ident_version_checked("PyCoreDataset", &i);

    let doc = DocString::new_method(format!(
        "Remove {DATA}, {ANALYSIS}, and {OTHER} segment data."
    ))
    .returns(DocReturn::new(PyClass::new_coretext(version)));

    let fun_args = doc.fun_args();
    let ret_path = doc.ret_path();

    let stub = doc.impl_method_stub(&i, "to_text");
    quote! {
        #stub

        #[pymethods]
        impl #i {
            #doc
            fn to_text(&self, #fun_args) -> #ret_path {
                self.0.clone().into_coretext().into()
            }
        }
    }
    .into()
}

// NOTE None of these types will trigger a compile error on mismatch because
// the are encapsulated by a newtype which doesn't have a direct mapping to a
// type in python. The only way to ensure things line up is using unit tests.
#[proc_macro]
pub fn impl_new_meas(input: TokenStream) -> TokenStream {
    let path: Path = syn::parse(input).unwrap();
    let name = path.segments.last().unwrap().ident.clone();
    let (base, version) = split_ident_version(&name);
    let is_temporal = match base.as_str() {
        "Temporal" => true,
        "Optical" => false,
        _ => panic!("must be either Optical or Temporal"),
    };

    let version_us_short = version.short_underscore();
    let version_short = version.short();

    let fun_ident = format_ident!("new_{version_us_short}");
    let fun = quote!(#path::#fun_ident);

    let lower_basename = base.to_lowercase();

    let wavelength = if version < Version::FCS3_1 {
        DocArg::new_meas_kw_ivar1(MeasKw::PnL2_0)
    } else {
        DocArg::new_meas_kw_ivar1(MeasKw::PnL3_1)
    };

    let peak_index = DocArg::new_meas_kw_ivar1(MeasKw::PKn);
    let peak_count = DocArg::new_meas_kw_ivar1(MeasKw::PKNn);

    let all_peak = [peak_index, peak_count];

    let filter = DocArg::new_meas_kw_ivar1(MeasKw::PnF);
    let power = DocArg::new_meas_kw_ivar1(MeasKw::PnO);
    let detector_type = DocArg::new_meas_kw_ivar1(MeasKw::PnT);
    let percent_emitted = DocArg::new_meas_kw_ivar1(MeasKw::PnP);
    let detector_voltage = DocArg::new_meas_kw_ivar1(MeasKw::PnV);

    let all_common_optical = [
        filter,
        power,
        detector_type,
        percent_emitted,
        detector_voltage,
    ];

    let calibration3_1 = DocArg::new_meas_kw_ivar(
        MeasKw::PnCALIBRATION3_1,
        Some("Tuple encodes slope and calibration units."),
    );

    let calibration3_2 = DocArg::new_meas_kw_ivar(
        MeasKw::PnCALIBRATION3_2,
        Some("Tuple encodes slope, intercept, and calibration units."),
    );

    let display = DocArg::new_meas_kw_ivar(
        MeasKw::PnD,
        Some(formatcp!(
            "First member of tuple encodes linear or log display \
             ({FALSE} and {TRUE} respectively). The float members encode \
             lower/upper and decades/offset for linear and log scaling respectively.",
        )),
    );

    let analyte = DocArg::new_meas_kw_ivar1(MeasKw::PnANALYTE);
    let feature = DocArg::new_meas_kw_ivar1(MeasKw::PnFEATURE);
    let detector_name = DocArg::new_meas_kw_ivar1(MeasKw::PnDET);
    let tag = DocArg::new_meas_kw_ivar1(MeasKw::PnTAG);
    let measurement_type = DocArg::new_meas_kw_ivar1(MeasKw::PnTYPEOptical);
    let has_type = DocArg::new_meas_kw_ivar1(MeasKw::PnTYPETemporal);

    let timestep = DocArg::new_ivar_rw(
        "timestep",
        PyAlias::new_timestep(),
        format!("Value of {TIMESTEP}."),
        false,
        |_, _| quote!(*self.0.as_ref()),
        |_, _| quote!(*self.0.as_mut() = timestep),
    );

    let longname = DocArg::new_meas_kw_ivar1(MeasKw::PnS);

    let all_common = [longname];

    let all_args: Vec<_> = match (version, is_temporal) {
        (Version::FCS2_0, true) => all_peak.into_iter().chain(all_common).collect(),
        (Version::FCS3_0, true) => once(timestep).chain(all_peak).chain(all_common).collect(),
        (Version::FCS3_1, true) => [timestep, display]
            .into_iter()
            .chain(all_peak)
            .chain(all_common)
            .collect(),
        (Version::FCS3_2, true) => [timestep, display]
            .into_iter()
            .chain([has_type])
            .chain(all_common)
            .collect(),
        (Version::FCS2_0 | Version::FCS3_0, false) => once(wavelength)
            .chain(all_peak)
            .chain(all_common_optical)
            .chain(all_common)
            .collect(),
        (Version::FCS3_1, false) => [wavelength, calibration3_1, display]
            .into_iter()
            .chain(all_peak)
            .chain(all_common_optical)
            .chain(all_common)
            .collect(),
        (Version::FCS3_2, false) => [
            wavelength,
            calibration3_2,
            display,
            analyte,
            feature,
            tag,
            measurement_type,
            detector_name,
        ]
        .into_iter()
        .chain(all_common_optical)
        .chain(all_common)
        .collect(),
    };

    let s = format!("FCS {version_short} {PN_ANY} keywords for {lower_basename} measurement.");
    let doc = DocString::new_class(s).args(all_args);

    let inner_args = doc.idents_into();

    let new_method = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #fun(#inner_args).into()
            }
        }
    };

    doc.into_impl_class(name, &path, new_method, None).1.into()
}

#[proc_macro]
pub fn impl_core_all_pkn(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PKn)
}

#[proc_macro]
pub fn impl_core_all_pknn(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PKNn)
}

#[proc_macro]
pub fn impl_core_all_pns(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnS)
}

#[proc_macro]
pub fn impl_core_all_pnf(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnF)
}

#[proc_macro]
pub fn impl_core_all_pno(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnO)
}

#[proc_macro]
pub fn impl_core_all_pnp(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnP)
}

#[proc_macro]
pub fn impl_core_all_pnt(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnT)
}

#[proc_macro]
pub fn impl_core_all_pnv(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnV)
}

#[proc_macro]
pub fn impl_core_all_pnl_old(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnL2_0)
}

#[proc_macro]
pub fn impl_core_all_pnl_new(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnL3_1)
}

#[proc_macro]
pub fn impl_core_all_pnd(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnD)
}

#[proc_macro]
pub fn impl_core_all_pndet(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnDET)
}

#[proc_macro]
pub fn impl_core_all_pncal3_1(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnCALIBRATION3_1)
}

#[proc_macro]
pub fn impl_core_all_pncal3_2(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnCALIBRATION3_2)
}

#[proc_macro]
pub fn impl_core_all_pntag(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnTAG)
}

#[proc_macro]
pub fn impl_core_all_pntype(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();

    let opt_pytype = PyStr::default().rstype(keyword_path("OpticalType"));
    let tmp_pytype = PyBool::default().rstype(keyword_path("TemporalType"));

    let inner_opt_rstype = opt_pytype.as_rust_type();
    let inner_tmp_rstype = tmp_pytype.as_rust_type();

    let doc_summary = format!("Value of {PNTYPE} for all measurements.");
    let doc_middle = format!(
        "A bool will be returned for the time measurement where \
         {TRUE} indicates it is set to {time}.",
        time = code_str("Time"),
    );

    let nce_path =
        parse_quote!(fireflow_core::text::named_vec::Element<#inner_tmp_rstype, #inner_opt_rstype>);

    // TODO exception if time channel in the wrong spot
    let full_pytype = PyUnion::new2(opt_pytype, tmp_pytype).rstype(nce_path);

    let doc = DocString::new_ivar(doc_summary, PyList::new1(full_pytype)).para(doc_middle);

    doc.into_impl_get_set(
        &i,
        "all_measurement_types",
        true,
        |_, _| {
            quote! {
                use type_families::{BifunctorOnce as _};
                self.0
                    .get_temporal_optical::<#inner_tmp_rstype, #inner_opt_rstype>()
                    .map(|e| e.bimap_once(|x| x.clone(), |y| y.clone()))
                    .collect()
            }
        },
        |n, _| quote!(Ok(self.0.set_temporal_optical2(#n)?)),
    )
    .into()
}

#[proc_macro]
pub fn impl_core_all_awh_pnfeature(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();

    let inner_pytype = PyOpt::new1(PyLiteral::new_awh_feature());

    let inner_rstype = inner_pytype.as_rust_type();

    let doc_summary = format!("Value of {PNFEATURE} (area/width/height) for all measurements.");
    let p0 = format!(
        "This should be the preferred way to get and set this keyword if one \
         knows that only {FEATURE_AREA_STR}, {FEATURE_WIDTH_STR}, and \
         {FEATURE_HEIGHT_STR} will be used for this dataset since it has a \
         well-defined type."
    );
    let p1 = format!("{UNIT} will be returned for the time measurement.");

    let nce_path = parse_quote!(fireflow_core::text::named_vec::NonCenterElement<#inner_rstype>);

    // TODO exception if time channel is in the wrong spot
    let full_pytype = PyUnion::new2(inner_pytype, PyTuple::default()).rstype(nce_path);

    let doc = DocString::new_ivar(doc_summary, PyList::new1(full_pytype)).paras([p0, p1]);

    doc.into_impl_get_set(
        &i,
        "all_awh_features",
        true,
        |_, _| quote!(self.0.awh_features().collect()),
        |n, _| quote!(Ok(self.0.set_awh_features(#n)?)),
    )
    .into()
}

#[proc_macro]
pub fn impl_core_get_all_other_pnfeature(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();

    let inner_pytype = PyOpt::new1(PyStr::default());
    let inner_rstype = inner_pytype.as_rust_type();

    let doc_summary = format!("Value of {PNFEATURE} (not area/width/height) for all measurements.");
    let p0 = format!(
        "Values which are not {FEATURE_AREA_STR}, {FEATURE_WIDTH_STR}, and \
         {FEATURE_HEIGHT_STR} will be returned as {NONE}."
    );
    let p1 = format!("{UNIT} will be returned for the time measurement.");

    let nce_path = parse_quote!(fireflow_core::text::named_vec::NonCenterElement<#inner_rstype>);

    let full_pytype = PyUnion::new2(inner_pytype, PyTuple::default()).rstype(nce_path);

    let doc = DocString::new_ivar(doc_summary, PyList::new1(full_pytype)).paras([p0, p1]);

    doc.into_impl_get(&i, "all_other_features", |_, _| {
        quote!(
            self.0
                .other_features()
                .map(|x| {
                    type_families::FunctorOnce::fmap_once(x, |y| {
                        type_families::FunctorOnce::fmap_once(y, |z| z.to_owned())
                    })
                })
                .collect()
        )
    })
    .into()
}

#[proc_macro]
pub fn impl_core_all_pnfeature(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnFEATURE)
}

#[proc_macro]
pub fn impl_core_all_pnanalyte(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    core_all_meas_attr(&i, MeasKw::PnANALYTE)
}

#[proc_macro]
pub fn impl_meas_awh_pnfeature(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();

    let pytype = PyOpt::new1(PyLiteral::new_awh_feature());

    let doc_summary = format!("Value of {PNFEATURE} (area/width/height).");
    let p = format!(
        "This should be the preferred way to get and set this keyword if one \
         knows that only {FEATURE_AREA_STR}, {FEATURE_WIDTH_STR}, and \
         {FEATURE_HEIGHT_STR} will be used since it has a well-defined type."
    );

    let doc = DocString::new_ivar(doc_summary, pytype).para(p);

    doc.into_impl_get_set(
        &i,
        "awh_feature",
        false,
        |_, _| quote!(self.0.awh_feature()),
        |n, _| quote!(self.0.set_awh_feature(#n)),
    )
    .into()
}

fn core_all_meas_attr(t: &Ident, kw: MeasKw) -> TokenStream {
    let kw_doc = kw.kw();
    let inner_pytype = kw.as_pytype();
    let is_optional = matches!(&inner_pytype, PyType::Option(_));
    let optical_only = kw.optical_only();

    let doc_summary = format!("Value of {kw_doc} for all measurements.");
    let doc_middle = optical_only.then_some(format!(
        "{UNIT} will be returned for time since {kw_doc} is not \
         defined for temporal measurements."
    ));

    let inner_rstype = inner_pytype.as_rust_type();

    let nce_path = parse_quote!(fireflow_core::text::named_vec::NonCenterElement<#inner_rstype>);

    // TODO exception if time channel is in the wrong spot
    let full_pytype = if optical_only {
        PyUnion::new2(inner_pytype, PyTuple::default())
            .rstype(nce_path)
            .into()
    } else {
        inner_pytype
    };

    let doc = DocString::new_ivar(doc_summary, PyList::new1(full_pytype)).paras(doc_middle);

    let second_once = quote!(type_families::BifunctorOnce::second_once);

    let get_optical_body = if is_optional {
        quote! {
            self.0
                .optical_opt()
                .map(|e| #second_once(e.0, |x| x.cloned()).into())
                .collect()
        }
    } else {
        quote! {
            self.0
                .optical::<#inner_rstype>()
                .map(|e| #second_once(e.0, |x| x.clone()).into())
                .collect()
        }
    };

    let get_body = if is_optional {
        quote!(self.0.meas_opt().map(|x| x.cloned()).collect())
    } else {
        quote!(self.0.meas::<#inner_rstype>().cloned().collect())
    };

    doc.into_impl_get_set(
        t,
        format!("all_{}", kw.fun_plural_name()),
        true,
        |_, _| {
            if optical_only {
                get_optical_body
            } else {
                get_body
            }
        },
        |n, _| {
            if optical_only {
                quote!(Ok(self.0.set_optical(#n)?))
            } else {
                quote!(Ok(self.0.set_meas(#n)?))
            }
        },
    )
    .into()
}

#[proc_macro]
pub fn impl_core_to_version_x_y(input: TokenStream) -> TokenStream {
    let i: Ident = syn::parse(input).unwrap();
    let (is_dataset, version) = split_ident_version_pycore(&i);
    let param_desc = "Choose what happens if conversion would result in data loss. \
                      This is most likely to happen when converting from a later \
                      to an earlier version, as many keywords from the later \
                      version may not exist in the earlier version. There is no \
                      place to keep these values so they must be discarded.";
    let (stubs, bodies): (Vec<_>, Vec<_>) = ALL_VERSIONS
        .iter()
        .filter(|&&v| v != version)
        .map(|&v| {
            let vsu = v.short_underscore();
            let vs = v.short();
            let fn_name_ = format!("to_version_{vsu}");
            let fn_name = format_ident!("{fn_name_}");
            let target_type = if is_dataset {
                PyClass::new_coredataset(v)
            } else {
                PyClass::new_coretext(v)
            };
            let param = DocArg::new_allow_loss_param(param_desc);
            let exc0 = PyException::new_pyreflow(PyreflowError::Conversion).desc(format!(
                "If keywords which are unsupported in FCS {vs} exist in current \
                 data and {loss_arg} is {FALSE}",
                loss_arg = arg(&param.argname),
            ));
            let exc1 = PyException::new_pyreflow(PyreflowError::Conversion).desc(format!(
                "If optional keywords are that are missing in current \
                 version are required in FCS {vs}"
            ));
            let target_pytype = target_type.as_rust_type();
            let doc = DocString::new_method(format!("Convert to FCS {vs}."))
                .arg(param)
                .returns(
                    DocReturn::new(target_type)
                        .desc(format!("A new class conforming to FCS {vs}."))
                        .exc([exc0, exc1]),
                );
            let stub = doc.impl_method_stub(&i, fn_name_);
            let body = quote! {
                #doc
                fn #fn_name(
                    &self,
                    allow_loss: fireflow_types::config::AllowLoss
                ) -> PyResult<#target_pytype> {
                    self.0.clone().try_convert(allow_loss).py_resolve_commutative().map(Into::into)
                }
            };
            (stub, body)
        })
        .unzip();

    quote! {
        #(#stubs)*

        #[pymethods]
        impl #i {
            #(#bodies)*
        }
    }
    .into()
}

#[proc_macro]
pub fn impl_gated_meas(input: TokenStream) -> TokenStream {
    let path: Path = syn::parse(input).unwrap();
    let name = path.segments.last().unwrap().ident.clone();

    let scale = DocArg::new_opt_ivar_rw(
        "scale",
        PyUnion::new_gate_scale(),
        format!(
            "The {gme} keyword. {UNIT} means linear scaling and 2-tuple \
             specifies decades and offset for log scaling.",
            gme = fcs_kw("$GmE")
        ),
        false,
        |n, _| quote!(self.0.#n.as_ref().cloned()),
        |n, _| quote!(self.0.#n = #n.into()),
    );

    let make_arg_str = |kw_name: &str, kw_sym: &str, t: &str| {
        let kw_path = keyword_path(t);
        DocArg::new_ivar_rw(
            kw_name,
            PyStr::default().rstype(kw_path),
            format!("The {} keyword.", fcs_kw(format!("$Gm{kw_sym}"))),
            false,
            |n, _| quote!(self.0.#n.clone()),
            |n, _| quote!(self.0.#n = #n),
        )
        .def_auto()
    };

    let filter = make_arg_str("filter", "F", "GateFilter");
    let longname = make_arg_str("longname", "S", "GateLongname");
    let detector_type = make_arg_str("detector_type", "T", "GateDetectorType");

    let make_arg_opt = |kw_name: &str, kw_sym: &str, pytype: ArgPyType| {
        DocArg::new_opt_ivar_rw(
            kw_name,
            pytype,
            format!("The {} keyword.", fcs_kw(format!("$Gm{kw_sym}"))),
            false,
            |n, _| quote!(self.0.#n.as_ref().cloned()),
            |n, _| quote!(self.0.#n = #n),
        )
    };

    let make_arg_float = |kw_name: &str, kw_sym: &str, t: &str| {
        let kw_path = keyword_path(t);
        let pytype = PyFloat::new_non_negative_float().rstype(kw_path);
        DocArg::new_opt_ivar_rw(
            kw_name,
            pytype,
            format!("The {} keyword.", fcs_kw(format!("$Gm{kw_sym}"))),
            false,
            |n, _| quote!(self.0.#n.as_ref().cloned()),
            |n, _| quote!(self.0.#n = #n),
        )
    };

    let percent_emitted = make_arg_float("percent_emitted", "P", "GatePercentEmitted");
    let detector_voltage = make_arg_float("detector_voltage", "V", "GateDetectorVoltage");

    let shortname_pytype = PyAlias::new_shortname().rstype(keyword_path("GateShortname"));
    let shortname = make_arg_opt("shortname", "N", shortname_pytype.into());

    let range_pytype = PyFloat::new_gate_range();
    let range = make_arg_opt("range", "R", range_pytype.into());

    let summary = format!("The {GM_ANY} keywords for one gated measurement.");
    let doc = DocString::new_class(summary)
        .arg(scale)
        .arg(filter)
        .arg(shortname)
        .arg(percent_emitted)
        .arg(range)
        .arg(longname)
        .arg(detector_type)
        .arg(detector_voltage);

    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #path::new(#inner_args).into()
            }
        }
    };

    doc.into_impl_class(name, &path, new, None).1.into()
}

#[proc_macro]
pub fn impl_new_fixed_ascii_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as NamedPath);
    let path = parsed.path;
    let name = parsed.name;
    let bare_path = path_strip_args(path.clone());

    let chars_param = DocArg::new_ivar_ro(
        "ranges",
        PyList::new1(PyAlias::new_ascii_range_value()),
        format!(
            "The range for each measurement. Equivalent to {PNR}. The value of \
             {PNB} will be derived from these and will be equivalent to the \
             number of digits for each value."
        ),
        |_, _| quote!(self.0.columns().iter().map(|c| c.value()).collect()),
    );

    let doc = DocString::new_class("A fixed-width ASCII data schema.").arg(chars_param);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new_ascii_u64(ranges).into()
            }
        }
    };

    let (pyname, class) =
        doc.into_impl_class(name.value(), &path, new, Some("pft.AsciiDataSchema"));

    let char_widths_doc =
        DocString::new_ivar("The width of each measurement.", PyList::new1(RsInt::U64)).para(
            format!(
                "Equivalent to {PNB}, which is the number of chars/digits used \
                 to encode data for a given measurement."
            ),
        );

    let char_widths = char_widths_doc.into_impl_get(&pyname, "char_widths", |_, _| {
        quote! {
            type_families::Functor::fmap(self.0.widths(), |x| u64::from(u8::from(x)))
        }
    });

    let datatype = make_data_schema_datatype(&pyname, "A");

    quote! {
        #class
        #char_widths
        #datatype
    }
    .into()
}

#[proc_macro]
pub fn impl_new_delim_ascii_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as NamedPath);
    let path = &parsed.path;
    let name = parsed.name;
    let bare_path = path_strip_args(path.clone());

    let ranges_param = DocArg::new_ivar_ro(
        "ranges",
        PyList::new1(PyAlias::new_delim_ascii_range()),
        format!(
            "The range for each measurement. Equivalent to the {PNR} keyword. \
             This is not used internally."
        ),
        |_, _| {
            quote! {
                let cs: &[_] = self.0.as_ref();
                cs.to_vec()
            }
        },
    );

    let doc = DocString::new_class("A delimited ASCII data schema.").arg(ranges_param);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new_ascii(ranges.into()).into()
            }
        }
    };

    let (pyname, class) = doc.into_impl_class(name.value(), path, new, Some("pft.AsciiDataSchema"));
    let datatype = make_data_schema_datatype(&pyname, "A");
    quote!(#class #datatype).into()
}

#[proc_macro]
pub fn impl_new_ordered_float_data_schema(input: TokenStream) -> TokenStream {
    const RANGES: &str = "ranges";
    let parsed = parse_macro_input!(input as SizedDataSchemaPath);
    let path = parsed.named_path.path;
    let name = parsed.named_path.name;
    let nbytes = parsed.nbytes;
    let nbits = nbytes.checked_mul(8).unwrap();
    let bare_path = path_strip_args(path.clone());
    let dt = if nbytes == 4 { "F" } else { "D" };

    let summary = format!("{nbits}-bit ordered float data schema.");

    let range_param = DocArg::new_ivar_ro(
        RANGES,
        PyList::new1(PyAlias::new_float_range(nbytes)),
        format!(
            "The range for each measurement. Corresponds to {PNR}. \
             This is not used internally.",
        ),
        |_, _| quote!(self.0.columns().iter().map(|c| c.clone()).collect()),
    );

    let byteord_param = DocArg::new_ivar_ro(
        "byteord",
        PyAlias::new_py_byteord(Some(nbytes)),
        "The byte order to use when encoding values.",
        |_, _| quote!(PyByteOrder::from(self.0.byte_order())),
    )
    .def_str(tk::BYTEORD_LITTLE.as_str());

    let make_doc = |args| DocString::new_class(summary).args(args);

    let doc = make_doc(vec![range_param, byteord_param]);
    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new(ranges.into(), byteord.into()).into()
            }
        }
    };
    let (pyname, class) =
        doc.into_impl_class(name.value(), &path, new, Some("pft.OrderedDataSchema"));

    let widths = make_byte_width(&pyname, nbytes);
    let datatype = make_data_schema_datatype(&pyname, dt);
    let is_float = make_data_schema_is_float(&pyname, true);
    quote!(#class #widths #datatype #is_float).into()
}

#[proc_macro]
pub fn impl_new_endian_float_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as SizedDataSchemaPath);
    let path = parsed.named_path.path;
    let name = parsed.named_path.name;
    let nbytes = parsed.nbytes;
    let nbits = nbytes.checked_mul(8).unwrap();
    let bare_path = path_strip_args(path.clone());
    let dt = if nbytes == 4 { "F" } else { "D" };

    let range_param = DocArg::new_ivar_ro(
        "ranges",
        PyList::new1(PyAlias::new_float_range(nbytes)),
        format!(
            "The range for each measurement. Corresponds to {PNR}. This is not \
             used internally."
        ),
        |_, _| quote!(self.0.columns().iter().map(|c| c.clone()).collect()),
    );

    let is_big_param = DocArgROIvar::new_endian_param();

    let doc = DocString::new_class(format!("{nbits}-bit endian float data schema"))
        .args([range_param, is_big_param]);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new(ranges.into(), endian).into()
            }
        }
    };

    let (pyname, class) =
        doc.into_impl_class(name.value(), &path, new, Some("pft.BigLittleDataSchema"));

    let widths = make_byte_width(&pyname, nbytes);
    let datatype = make_data_schema_datatype(&pyname, dt);
    let is_float = make_data_schema_is_float(&pyname, true);

    quote!(#class #widths #datatype #is_float).into()
}

#[proc_macro]
pub fn impl_new_ordered_uint_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as NamedPath);
    let name = parsed.name;
    let path = parsed.path;
    let bare_path = path_strip_args(path.clone());

    let ranges_param = DocArg::new_uint_ranges_ivar();
    let width_param = DocArg::new_byte_width_ivar();
    let byteord_param = DocArg::new_ivar_ro(
        "byteord",
        PyAlias::new_py_byteord(None),
        "The byte order to use when encoding values.",
        |_, _| quote!(self.0.byte_order().into()),
    )
    .def_str(tk::BYTEORD_LITTLE.as_str());

    let doc =
        DocString::new_class("An integer data schema with any byte order and a single width.")
            .arg(ranges_param)
            .arg(width_param)
            .arg(byteord_param);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                Ok(#bare_path::new_ordered_uint(ranges, &byte_width, byteord)?.into())
            }
        }
    };

    let (pyname, class) =
        doc.into_impl_class(name.value(), &path, new, Some("pft.OrderedDataSchema"));
    let datatype = make_data_schema_datatype(&pyname, "I");
    let is_float = make_data_schema_is_float(&pyname, false);
    quote!(#class #datatype #is_float).into()
}

#[proc_macro]
pub fn impl_new_single_uint_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as NamedPath);
    let name = parsed.name;
    let path = parsed.path;
    let bare_path = path_strip_args(path.clone());

    let ranges_param = DocArg::new_uint_ranges_ivar();
    let width_param = DocArg::new_byte_width_ivar();
    let is_big_param = DocArgROIvar::new_endian_param();

    let doc = DocString::new_class("A single-width integer data schema.")
        .arg(ranges_param)
        .arg(width_param)
        .arg(is_big_param);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> PyResult<Self> {
                Ok(#bare_path::new_single_uint(ranges, &byte_width, endian)?.into())
            }
        }
    };

    let (pyname, class) = doc.into_impl_class(
        name.value(),
        &path,
        new,
        Some("pft.BigLittleDataSchema, pft.MatrixDataSchema"),
    );
    let datatype = make_data_schema_datatype(&pyname, "I");
    let is_float = make_data_schema_is_float(&pyname, false);
    quote!(#class #datatype #is_float).into()
}

#[proc_macro]
pub fn impl_new_variable_uint_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as NamedPath);
    let name = parsed.name;
    let path = parsed.path;
    let bare_path = path_strip_args(path.clone());

    let ranges_param: DocArgROIvar = DocArg::new_ivar_ro(
        "ranges",
        PyList::new1(PyAlias::new_variable_bitmask()),
        "The width and range of each measurement.",
        |_, _| quote!(self.0.columns().iter().map(|c| (*c).into()).collect()),
    );

    let is_big_param = DocArgROIvar::new_endian_param();

    let doc = DocString::new_class("A mixed-width integer data schema.")
        .args([ranges_param, is_big_param]);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new(ranges.into(), endian).into()
            }
        }
    };

    let (pyname, class) = doc.into_impl_class(
        name.value(),
        &path,
        new,
        Some("pft.BigLittleDataSchema, pft.NumericDataSchema"),
    );

    let byte_widths = DocString::new_ivar(
        "The width of each measurement in bytes.",
        PyList::new1(PyAlias::new_arg_bytes()),
    )
    .para(format!(
        "This corresponds to the value of {PNB} for each measurement \
         divided by 8. Values for each measurement may be different."
    ))
    .into_impl_get(&pyname, "byte_widths", |_, _| quote!(self.0.byte_widths()));

    let datatype = make_data_schema_datatype(&pyname, "I");
    let is_float = make_data_schema_is_float(&pyname, false);
    quote!(#class #datatype #is_float #byte_widths).into()
}

#[proc_macro]
pub fn impl_new_mixed_data_schema(input: TokenStream) -> TokenStream {
    let parsed = parse_macro_input!(input as NamedPath);
    let name = parsed.name;
    let path = parsed.path;
    let bare_path = path_strip_args(path.clone());

    let range_pytype = PyList::new1(PyAlias::new_mixed_range());
    let types_param: DocArgROIvar = DocArg::new_ivar_ro(
        "typed_ranges",
        range_pytype,
        "The type and range for each measurement.",
        |_, _| quote!(self.0.columns().iter().map(|c| c.clone()).collect()),
    );

    let is_big_param = DocArgROIvar::new_endian_param();

    let doc = DocString::new_class("A mixed-type data schema.").args([types_param, is_big_param]);

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new(typed_ranges.into(), endian).into()
            }
        }
    };

    let (pyname, class) =
        doc.into_impl_class(name.value(), &path, new, Some("pft.BigLittleDataSchema"));

    let byte_widths = DocString::new_ivar(
        "The width of each measurement in bytes.",
        PyList::new1(RsInt::U32),
    )
    .para(format!(
        "For numeric columns, this corresponds to the value of {PNB}  \
         divided by 8. For ASCII columns, this corresponds to {PNB} exactly."
    ))
    .into_impl_get(&pyname, "byte_widths", |_, _| quote!(self.0.byte_widths()));

    quote!(#class #byte_widths).into()
}

#[proc_macro]
pub fn impl_new_gate_uni_regions(input: TokenStream) -> TokenStream {
    let path: Path = syn::parse(input).unwrap();
    make_gate_region(&path, true)
}

#[proc_macro]
pub fn impl_new_gate_bi_regions(input: TokenStream) -> TokenStream {
    let path: Path = syn::parse(input).unwrap();
    make_gate_region(&path, false)
}

#[proc_macro]
pub fn impl_new_gate_uni_regions_3_0(input: TokenStream) -> TokenStream {
    let path: Path = syn::parse(input).unwrap();
    make_gate_region3_0(&path, true)
}

#[proc_macro]
pub fn impl_new_gate_bi_regions_3_0(input: TokenStream) -> TokenStream {
    let path: Path = syn::parse(input).unwrap();
    make_gate_region3_0(&path, false)
}

fn make_gate_region3_0(path: &Path, is_uni: bool) -> TokenStream {
    let region_ident = path.segments.last().unwrap().ident.clone();

    let mk_index = |which, name| {
        let index_desc = format!(
            "The {which} corresponding to either a gating or a physical \
             measurement (the {m} and {n} in the {GM_ANY} or {PN_ANY} \
             keywords).",
            m = fcs_kw("m"),
            n = fcs_kw("n"),
        );
        DocArg::new_ivar_ro(
            name,
            PyInt::new_usize(),
            index_desc,
            |n, _| quote!(self.0.#n()),
        )
    };

    let mk_summary = |r| format!("Make a new FCS 3.0/3.1-compatible {r} region");

    let doc = if is_uni {
        let index_arg = mk_index("index", "index");
        let gate_arg = DocArg::new_unigate_ivar();
        let is_gate_arg = DocArg::new_is_gate_ivar("is_gate", "index");
        let summary = mk_summary("univariate");
        DocString::new_class(summary).args([index_arg, gate_arg, is_gate_arg])
    } else {
        let x_arg = mk_index("x-index", "x_index");
        let y_arg = mk_index("y-index", "y_index");
        let gate_arg = DocArg::new_bigate_ivar();
        let x_is_gate_arg = DocArg::new_is_gate_ivar("x_is_gate", "x_index");
        let y_is_gate_arg = DocArg::new_is_gate_ivar("y_is_gate", "y_index");
        let summary = mk_summary("bivariate");
        let args = [x_arg, y_arg, gate_arg, x_is_gate_arg, y_is_gate_arg];
        DocString::new_class(summary).args(args)
    };

    let name = format!("{region_ident}3_0");
    let bare_path = path_strip_args(path.clone());
    let inner_args = doc.idents_into();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path::new3_0(#inner_args).into()
            }
        }
    };

    doc.into_impl_class(name, path, new, None).1.into()
}

// TODO doc exceptions here
fn make_gate_region(path: &Path, is_uni: bool) -> TokenStream {
    let index_name = if is_uni { "index" } else { "x/y indices" };
    let region_ident = path.segments.last().unwrap().ident.clone();

    let index_path_inner = if let PathArguments::AngleBracketed(xs) =
        path.segments.last().unwrap().arguments.clone()
    {
        if let GenericArgument::Type(Type::Path(p)) = xs.args.first().unwrap() {
            p.path.clone()
        } else {
            panic!("could not get index type")
        }
    } else {
        panic!("no generic args")
    };

    let index_rstype_inner = index_path_inner.segments.last().unwrap().ident.clone();
    let index_rsname = index_rstype_inner.to_string();

    let index_pair = keyword_path("IndexPair");

    let (summary_version, suffix, index_desc, index_pytype_inner) = match index_rsname.as_str() {
        "GateIndex" => (
            "2.0",
            "2_0",
            format!(
                "The {index_name} corresponding to a gating measurement \
                 (the {m} in the {GM_ANY} keywords).",
                m = fcs_kw("m")
            ),
            PyInt::new_gate_index().into(),
        ),
        "MeasOrGateIndex" => {
            let k = if is_uni { "Must" } else { "Each must" };
            (
                "3.0/3.1",
                "3_0",
                format!(
                    "The {index_name} corresponding to either a gating or a physical \
                     measurement (the {m} and {n} in the {GM_ANY} or {PN_ANY} \
                     keywords). {k} be a string like either {gi} or {pi} where \
                     {i} is an integer and the prefix corresponds to a gating or \
                     physical measurement respectively.",
                    m = fcs_kw("m"),
                    n = fcs_kw("n"),
                    gi = code_str("G<I>"),
                    pi = code_str("P<I>"),
                    i = code("<I>"),
                ),
                PyType::from(PyStr::new_meas_or_gate_index()),
            )
        }
        "PrefixedMeasIndex" => (
            "3.2",
            "3_2",
            format!(
                "The {index_name} corresponding to a physical measurement \
                 (the {n} in the {PN_ANY} keywords).",
                n = fcs_kw("n"),
            ),
            PyInt::new_prefixed_meas_index().into(),
        ),
        _ => panic!("unknown index type"),
    };

    let (region_name, index_pytype, gate_argname, gate_pytype, gate_desc) = if is_uni {
        (
            "univariate",
            index_pytype_inner,
            "gate",
            PyType::from(PyTuple::new_unigate()),
            "The lower and upper bounds of the gate.",
        )
    } else {
        (
            "bivariate",
            repeat_n(index_pytype_inner, 2)
                .collect::<PyTuple<_>>()
                .rstype(parse_quote!(#index_pair<#index_path_inner>))
                .into(),
            "vertices",
            PyList::new_vertices().into(),
            "The vertices of a polygon gate. Must not be empty.",
        )
    };

    let summary = format!("Make a new FCS {summary_version}-compatible {region_name} region");

    let index_arg = DocArg::new_ivar_ro("index", index_pytype, index_desc, |_, _| {
        quote!(self.0.index)
    });
    let gate_arg = DocArg::new_ivar_ro(
        gate_argname,
        gate_pytype,
        gate_desc,
        |n, _| quote!(self.0.#n.clone()),
    );

    let doc = DocString::new_class(summary).args([index_arg, gate_arg]);

    let name = format!("{region_ident}{suffix}");
    let bare_path = path_strip_args(path.clone());
    let inner_args: Vec<_> = doc.args.iter().map(IsDocArg::record_into).collect();

    let new = |fun_args| {
        quote! {
            fn new(#fun_args) -> Self {
                #bare_path { #(#inner_args),* }.into()
            }
        }
    };

    doc.into_impl_class(name, path, new, None).1.into()
}

/// Macro arg for implementing a python class around a path.
///
/// Unlike using the path directly, the name of the python class does not need
/// to match the path.
struct NamedPath {
    name: LitStr,
    _comma: Comma,
    path: Path,
}

impl Parse for NamedPath {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        Ok(Self {
            name: input.parse()?,
            _comma: input.parse()?,
            path: input.parse()?,
        })
    }
}

/// Macro arg for making data schema classes with a fixed size.
struct SizedDataSchemaPath {
    named_path: NamedPath,
    nbytes: usize,
}

impl Parse for SizedDataSchemaPath {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let named_path = input.parse()?;
        let _: Comma = input.parse()?;
        let nbytes = input
            .parse::<LitInt>()?
            .base10_parse::<usize>()
            .expect("Number of bytes must be an unsigned integer");
        Ok(Self { named_path, nbytes })
    }
}

/// Macro args for implementing read functions for both position and multiple datasets
struct ReadPaths2 {
    path0: Path,
    path1: Path,
}

impl Parse for ReadPaths2 {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let path0 = input.parse::<Path>()?;
        let _: Comma = input.parse()?;
        let path1 = input.parse::<Path>()?;
        Ok(Self { path0, path1 })
    }
}

/// Macro args to parse 3 paths
struct ReadPaths3 {
    path0: Path,
    path1: Path,
    path2: Path,
}

impl Parse for ReadPaths3 {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let path0 = input.parse::<Path>()?;
        let _: Comma = input.parse()?;
        let path1 = input.parse::<Path>()?;
        let _: Comma = input.parse()?;
        let path2 = input.parse::<Path>()?;
        Ok(Self {
            path0,
            path1,
            path2,
        })
    }
}

/// Macro args for implementing new Core* classes
struct NewCoreInfo {
    coretext_path: Path,
    coredataset_path: Path,
    coretext_name: Ident,
    coredataset_name: Ident,
    version: Version,
}

impl Parse for NewCoreInfo {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let coretext_path = input.parse::<Path>()?;
        let _: Comma = input.parse()?;
        let coredataset_path = input.parse::<Path>()?;
        let coretext_name = coretext_path.segments.last().unwrap().ident.clone();
        let coredataset_name = coredataset_path.segments.last().unwrap().ident.clone();
        let v0 = split_ident_version_checked("CoreTEXT", &coretext_name);
        let v1 = split_ident_version_checked("CoreDataset", &coredataset_name);
        assert!(v0 == v1, "Versions don't match");
        Ok(Self {
            coretext_path,
            coredataset_path,
            coretext_name,
            coredataset_name,
            version: v0,
        })
    }
}

// /// Macro args for implementing new ordered data schema
// struct OrderedDataSchemaInfo {
//     nbytes: usize,
//     is_float: bool,
// }

// impl Parse for OrderedDataSchemaInfo {
//     fn parse(input: ParseStream) -> syn::Result<Self> {
//         let nbytes = input
//             .parse::<LitInt>()?
//             .base10_parse::<usize>()
//             .expect("Number of bytes must be an unsigned integer");
//         let _: Comma = input.parse()?;
//         let is_float = input.parse::<LitBool>()?.value();
//         Ok(Self { nbytes, is_float })
//     }
// }

/// A docstring for any python function/method/class
#[derive(Clone, new)]
struct DocString<A, R, S> {
    summary: String,
    paragraphs: Vec<String>,
    args: A,
    returns: R,
    _selfarg: PhantomData<S>,
}

type ClassDocString = DocString<Vec<AnyDocArg>, (), NoSelf>;
type MethodDocString = DocString<Vec<DocArgParam>, Option<DocReturn<RetPyType>>, SelfArg>;
type FunDocString = DocString<Vec<DocArgParam>, Option<DocReturn<RetPyType>>, NoSelf>;
type IvarDocString = DocString<(), DocReturn<ArgPyType>, SelfArg>;

/// Represents a method which does not have a self arg
struct NoSelf;

/// Represents a method which has a self arg
struct SelfArg;

/// The origin of a segment
#[derive(Clone, Copy)]
enum SegmentSrc {
    Header,
    Any,
}

/// Any python argument documentation type
#[derive(Clone, From, Display)]
enum AnyDocArg {
    RWIvar(DocArgRWIvar),
    ROIvar(DocArgROIvar),
    Param(DocArgParam),
}

type DocArgRWIvar = DocArg<GetSetMethods>;
type DocArgROIvar = DocArg<GetMethod>;
type DocArgParam = DocArg<NoMethods>;

/// Python documentation for one argument
#[derive(Clone, new, AsRef)]
struct DocArg<T> {
    /// Name of the arg
    #[new(into)]
    argname: String,

    /// Python type of the arg
    #[as_ref(ArgPyType)]
    #[new(into)]
    pytype: ArgPyType,

    /// Description of the arg as to be shown in docs
    #[new(into)]
    desc: String,

    /// Default value of the arg
    default: Option<DocDefault>,

    /// Methods to get/set the arg
    methods: T,
}

/// Denotes that a Python argument does not have get/set methods
#[derive(Clone)]
struct NoMethods;

/// Get methods for a python argument
#[derive(Clone)]
struct GetMethod(TokenStream2);

/// Get and set methods for a python argument
#[derive(new, Clone)]
struct GetSetMethods {
    get: TokenStream2,
    set: TokenStream2,
}

/// Default value for a Python argument
#[derive(Clone)]
enum DocDefault {
    Auto,
    Int(usize),
    Float(f64),
    Str(String),
}

/// Return value for a python method/function
#[derive(Clone)]
struct DocReturn<T> {
    rtype: T,
    desc: Option<String>,
    // TODO this should always be empty for ivars
    exceptions: Vec<ReturnPyException>,
}

// this is equivalent to returning `()` in Rust and `None` in Python
impl<T> Default for DocReturn<PyType<T>>
where
    PyTuple<T>: Into<PyType<T>>,
{
    fn default() -> Self {
        Self::new(PyTuple::default().into())
    }
}

/// Documentation for a Python exception
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct PyException {
    pyname: String,
    desc: Option<String>,
}

#[derive(Display, Clone, Copy)]
enum PyreflowError {
    #[display("FileLayoutError")]
    FileLayout,
    #[display("ParseKeyError")]
    ParseKey,
    #[display("ParseKeywordValueError")]
    ParseKeywordValue,
    #[display("InvalidKeywordValueError")]
    InvalidKeywordValue,
    #[display("ExtraKeywordError")]
    ExtraKeyword,
    #[display("ConversionError")]
    Conversion,
    #[display("RelationalError")]
    Relational,
    #[display("EventDataError")]
    EventData,
    #[display("DataLossError")]
    DataLoss,
    #[display("ConfigError")]
    Config,
}

impl PyreflowError {
    fn fmt_ref(self) -> String {
        format!(":py:exc:`~pyreflow.{self}`")
    }
}

/// A Python exceptiion returned from a function
#[derive(Clone, PartialEq, Eq, Hash, From)]
struct ReturnPyException(PyException);

/// A Python exceptiion thrown when an argument value is converted into Rust
#[derive(Clone, PartialEq, Eq, Hash, new)]
struct ArgPyException {
    inner: PyException,
    argmod: ExcNameMod,
}

/// A wrapper that modifies the origin name of an exception
#[derive(Clone, PartialEq, Eq, Hash, Default, PartialOrd, Ord)]
enum ExcNameMod {
    #[default]
    NoMod,
    /// For tuples, adds "field 1 in {}"
    Field(NEVec<usize>, Box<Self>),
    /// For lists, adds "any in {}"
    List(Box<Self>),
    /// For dict keys, adds "dict key in {}"
    DictKey(Box<Self>),
    /// For dict keys, adds "dict value in {}"
    DictVal(Box<Self>),
}

/// A Python exception attached to at least one argmenent
#[derive(new)]
struct NamedPyException {
    names: NEVec<String>,
    inner: ArgPyException,
}

/// A Python type associated with an argument or return value
#[derive(Clone, From, Display, PartialEq, Hash, Eq)]
enum PyType<E> {
    #[from]
    Str(PyStr<E>),
    #[from]
    Bool(PyBool<E>),
    #[from]
    Bytes(PyBytes<E>),
    #[from(RsInt)]
    #[from(PyInt<E>)]
    Int(PyInt<E>),
    #[from(RsFloat)]
    #[from(PyFloat<E>)]
    Float(PyFloat<E>),
    #[from]
    Decimal(PyDecimal<E>),
    #[from]
    Datetime(PyDatetime<E>),
    #[from]
    Date(PyDate<E>),
    #[from]
    Time(PyTime<E>),
    #[from(PyOpt<E>)]
    Option(Box<PyOpt<E>>),
    #[from(PyDict<E>)]
    Dict(Box<PyDict<E>>),
    #[from]
    Tuple(PyTuple<E>),
    #[from(PyList<E>)]
    List(Box<PyList<E>>),
    #[from]
    StrLiteral(PyStrLiteral),
    #[from]
    IntLiteral(PyIntLiteral),
    #[from]
    PyClass(PyClass<E>),
    #[from(PyAlias<E>)]
    PyAlias(Box<PyAlias<E>>),
    #[from(PyUnion<E>)]
    Union(Box<PyUnion<E>>),
    // used as a a placefholder when this struct is used to define defaults for
    // complex types (something like a "([], {})")
    Dummy,
}

type ArgPyType = PyType<ArgPyException>;
type RetPyType = PyType<()>;

/// A "broken-down" python type.
///
/// This is mostly used to resolve the ambiguities that arise when dealing with
/// "Option" (in rust) as "X | None" (in Python) and the ugly implications this
/// has with Enums and Unions.
#[derive(PartialEq, Hash, Eq, Clone)]
enum PyAtom<R> {
    Str,
    Bool,
    Bytes,
    Int,
    Float,
    Decimal,
    Datetime,
    Date,
    Time,
    None,
    Dict(Box<Self>, Box<Self>),
    Tuple(Vec<Self>),
    List(Box<Self>),
    StrLiteral(PyStrLiteral),
    IntLiteral(PyIntLiteral),
    PyClass(PyClass<R>),
    PyAlias(PyAlias<R>),
    Union(Box<Self>, Box<Self>, Vec<Self>),
}

/// A Python 'int'
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyInt<E> {
    rs: RsInt,
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'float'
#[derive(Clone, From, new, PartialEq, Hash, Eq)]
struct PyFloat<E> {
    #[from]
    rs: RsFloat,
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'str'
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyStr<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'bool'
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyBool<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'bytes'
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyBytes<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

// TODO what is the point of this? Decimal isn't used anywhere
/// A Python 'Decimal' class
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyDecimal<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'datetime.time' class
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyTime<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'datetime.date' class
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyDate<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'datetime.datetime' class
#[derive(Clone, Default, new, PartialEq, Hash, Eq)]
struct PyDatetime<E> {
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'typing.Literal'
#[derive(Clone, PartialEq, Hash, Eq, new)]
struct PyLiteral<T> {
    head: T,
    tail: Vec<T>,
    rstype: Option<Path>,
    default_index: Option<usize>,
}

type PyStrLiteral = PyLiteral<&'static str>;
type PyIntLiteral = PyLiteral<u32>;

/// A Python 'Optional[X]' aka 'X | None'
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyOpt<R> {
    #[new(into)]
    inner: PyType<R>,
    #[new(into)]
    rstype: Option<Path>,
    // hack to get the inner default if the rust type above defaults to it
    // rather than None
    default_from_inner: bool,
}

/// A Python 'dict[X, Y]'
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyDict<E> {
    #[new(into)]
    key: PyType<E>,
    #[new(into)]
    value: PyType<E>,
    #[new(into)]
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'list[X]'
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyList<E> {
    #[new(into)]
    inner: PyType<E>,
    #[new(into)]
    rstype: Option<Path>,
    exc: Option<E>,
}

/// An arbitrary Python class
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyClass<E> {
    #[new(into)]
    pyname: String,
    #[new(into)]
    docpath: Vec<String>,
    #[new(into)]
    stubpath: Vec<String>,
    #[new(into)]
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A type alias, possibly with generics
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyAlias<E> {
    #[new(into)]
    pyname: String,
    #[new(into)]
    docpath: Vec<String>,
    #[new(into)]
    stubpath: Vec<String>,
    generics: Vec<PyType<E>>,
    #[new(into)]
    rstype: Option<Path>,
    #[new(into)]
    default_pytype: Option<PyType<E>>,
    exc: Option<E>,
}

/// A Python 'Union[...]' aka 'A | B | ...'
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyUnion<E> {
    #[new(into)]
    head0: PyType<E>,
    #[new(into)]
    head1: PyType<E>,
    tail: Vec<PyType<E>>,
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A Python 'tuple[...]'
#[derive(Clone, new, PartialEq, Hash, Eq)]
struct PyTuple<E> {
    inner: Vec<PyType<E>>,
    rstype: Option<Path>,
    exc: Option<E>,
}

/// A rust integer type for use in making a python int more specific
#[derive(Clone, PartialEq, Hash, Eq)]
enum RsInt {
    U8,
    U16,
    U32,
    U64,
    U128,
    I32,
    I128,
    Usize,
    NonZeroU8,
    NonZeroU64,
    NonZeroUsize,
}

/// A rust float type for use in making a python float more specific
#[derive(Clone, PartialEq, Hash, Eq)]
enum RsFloat {
    F32,
}

/// Any segment (not HEADER).
#[derive(Clone, Copy)]
enum AnySegment {
    PrimaryTEXT,
    SuppTEXT,
    Data,
    Analysis,
    Other,
}

/// Any "simple" metaroot keyword that can be accessed with one ivar.
#[derive(Clone, Copy)]
enum Kw {
    Mode,
    Mode3_2,
    Cyt,
    Cyt3_2,
    Abrt,
    Com,
    Cells,
    Exp,
    Fil,
    Inst,
    Lost,
    Op,
    Proj,
    Smno,
    Src,
    Sys,
    Cytsn,
    Unicode,
    CSVBits,
    CSTot,
    LastModifier,
    LastModified,
    Originality,
    Plateid,
    Platename,
    Wellid,
    Vol,
    Flowrate,
    Carrierid,
    Carriertype,
    Locationid,
    UnstainedInfo,
    Spillover,
    UnstainedCenters,
    Tr,
}

/// Any "simple" measurement keyword that can be accessed with one ivar.
#[derive(Clone, Copy)]
enum MeasKw {
    // PnETemporal,
    PnS,
    PnF,
    PnL2_0,
    PnL3_1,
    PnO,
    PnT,
    PnP,
    PnV,
    PnCALIBRATION3_1,
    PnCALIBRATION3_2,
    PnD,
    PnDET,
    PnTAG,
    PnTYPETemporal,
    PnTYPEOptical,
    PnFEATURE,
    PnANALYTE,
    PKn,
    PKNn,
}

/// FCS Version
#[derive(PartialEq, Eq, PartialOrd, Clone, Copy)]
enum Version {
    FCS2_0,
    FCS3_0,
    FCS3_1,
    FCS3_2,
}

/// A type which represents 'Self' in python (or not)
trait IsSelfArg {
    const ARG: Option<&'static str>;
}

/// A type which can be converted to a tokenstream representing get/set rust methods
trait IsMethods {
    fn quoted_methods(&self) -> TokenStream2;
}

/// A Python type which has a Rust type (as a quoted path)
trait HasRustPath {
    fn as_rust_type(&self) -> Type;
}

/// Defines argument properties for given methods configurations
trait IsArgType {
    const TYPENAME: &str;
    const ARGTYPE: &str;

    fn readonly() -> Option<bool>;
}

/// General methods for args which may be documented
trait IsDocArg {
    fn argname(&self) -> &str;

    fn pytype(&self) -> &ArgPyType;

    // fn desc(&self) -> &str;

    fn default(&self) -> Option<&DocDefault>;

    fn fun_arg(&self) -> TokenStream2;

    fn ident(&self) -> Ident;

    fn ident_into(&self) -> TokenStream2;

    fn record_into(&self) -> TokenStream2;

    fn arg_stub(&self) -> String;
}

/// A pytype which may be converted to a pyatom
trait AsPyAtom<R> {
    fn as_atom(&self) -> PyAtom<R>;
}

impl IsSelfArg for NoSelf {
    const ARG: Option<&'static str> = None;
}

impl IsSelfArg for SelfArg {
    const ARG: Option<&'static str> = Some("self");
}

impl IsMethods for NoMethods {
    fn quoted_methods(&self) -> TokenStream2 {
        quote!()
    }
}

impl IsMethods for GetMethod {
    fn quoted_methods(&self) -> TokenStream2 {
        let g = &self.0;
        quote! {
            #[getter]
            #g
        }
    }
}

impl IsMethods for GetSetMethods {
    fn quoted_methods(&self) -> TokenStream2 {
        let g = &self.get;
        let s = &self.set;
        quote! {
            #[getter]
            #g
            #[setter]
            #s
        }
    }
}

impl IsMethods for AnyDocArg {
    fn quoted_methods(&self) -> TokenStream2 {
        match self {
            Self::Param(x) => x.quoted_methods(),
            Self::ROIvar(x) => x.quoted_methods(),
            Self::RWIvar(x) => x.quoted_methods(),
        }
    }
}

impl<E> HasRustPath for PyType<E> {
    fn as_rust_type(&self) -> Type {
        match self {
            Self::Str(x) => x.as_rust_type(),
            Self::Bool(x) => x.as_rust_type(),
            Self::Bytes(x) => x.as_rust_type(),
            Self::Int(x) => x.as_rust_type(),
            Self::Float(x) => x.as_rust_type(),
            Self::Decimal(x) => x.as_rust_type(),
            Self::Datetime(x) => x.as_rust_type(),
            Self::Date(x) => x.as_rust_type(),
            Self::Time(x) => x.as_rust_type(),
            Self::Option(x) => x.as_rust_type(),
            Self::Dict(x) => x.as_rust_type(),
            Self::List(x) => x.as_rust_type(),
            Self::Tuple(x) => x.as_rust_type(),
            Self::Union(x) => x.as_rust_type(),
            Self::StrLiteral(x) => x.as_rust_type(),
            Self::IntLiteral(x) => x.as_rust_type(),
            Self::PyClass(x) => x.as_rust_type(),
            Self::PyAlias(x) => x.as_rust_type(),
            Self::Dummy => panic!("Dummy type does not have rust type"),
        }
    }
}

macro_rules! impl_has_rust_path {
    ($t:ident, $p:path) => {
        impl<E> HasRustPath for $t<E> {
            fn as_rust_type(&self) -> Type {
                if let Some(x) = self.rstype.as_ref() {
                    parse_quote!(#x)
                } else {
                    parse_quote!($p)
                }
            }
        }
    };
}

impl_has_rust_path!(PyStr, String);
impl_has_rust_path!(PyBool, bool);
impl_has_rust_path!(PyBytes, Vec<u8>);
impl_has_rust_path!(PyDecimal, bigdecimal::BigDecimal);
impl_has_rust_path!(PyDate, chrono::NaiveDate);
impl_has_rust_path!(PyTime, chrono::NaiveTime);
impl_has_rust_path!(PyDatetime, chrono::DateTime<chrono::FixedOffset>);

impl<E> HasRustPath for PyOpt<E> {
    fn as_rust_type(&self) -> Type {
        if let Some(x) = self.rstype.as_ref() {
            parse_quote!(#x)
        } else {
            let i = self.inner.as_rust_type();
            parse_quote!(Option<#i>)
        }
    }
}

impl<E> HasRustPath for PyDict<E> {
    fn as_rust_type(&self) -> Type {
        if let Some(x) = self.rstype.as_ref() {
            parse_quote!(#x)
        } else {
            let k = &self.key.as_rust_type();
            let v = &self.value.as_rust_type();
            parse_quote!(hashbrown::HashMap<#k, #v>)
        }
    }
}

impl<E> HasRustPath for PyTuple<E> {
    fn as_rust_type(&self) -> Type {
        if let Some(x) = self.rstype.as_ref() {
            parse_quote!(#x)
        } else {
            let vs: Vec<_> = self.inner.iter().map(HasRustPath::as_rust_type).collect();
            parse_quote!((#(#vs),*))
        }
    }
}

impl<E> HasRustPath for PyList<E> {
    fn as_rust_type(&self) -> Type {
        if let Some(x) = self.rstype.as_ref() {
            parse_quote!(#x)
        } else {
            let v = &self.inner.as_rust_type();
            parse_quote!(Vec<#v>)
        }
    }
}

impl<E> HasRustPath for PyClass<E> {
    fn as_rust_type(&self) -> Type {
        let x = self
            .rstype
            .as_ref()
            .expect("PyClass does not have a rust type");
        parse_quote!(#x)
    }
}

impl<E> HasRustPath for PyAlias<E> {
    fn as_rust_type(&self) -> Type {
        let x = self
            .rstype
            .as_ref()
            .expect("PyAlias does not have a rust type");
        parse_quote!(#x)
    }
}

impl<T> HasRustPath for PyLiteral<T> {
    fn as_rust_type(&self) -> Type {
        let x = self
            .rstype
            .as_ref()
            .expect("PyLiteral does not have a rust type");
        parse_quote!(#x)
    }
}

impl<E> HasRustPath for PyUnion<E> {
    fn as_rust_type(&self) -> Type {
        let x = &self
            .rstype
            .as_ref()
            .expect("PyUnion does not have a rust type");
        parse_quote!(#x)
    }
}

macro_rules! impl_prim_num {
    ($t:ident) => {
        impl<E> HasRustPath for $t<E> {
            fn as_rust_type(&self) -> Type {
                if let Some(x) = self.rstype.as_ref() {
                    parse_quote!(#x)
                } else {
                    self.rs.as_rust_type()
                }
            }
        }
    };
}

impl_prim_num!(PyInt);
impl_prim_num!(PyFloat);

impl HasRustPath for RsInt {
    fn as_rust_type(&self) -> Type {
        match self {
            Self::U8 => parse_quote!(u8),
            Self::U16 => parse_quote!(u16),
            Self::U32 => parse_quote!(u32),
            Self::U64 => parse_quote!(u64),
            Self::U128 => parse_quote!(u128),
            Self::I128 => parse_quote!(i128),
            Self::Usize => parse_quote!(usize),
            Self::NonZeroU8 => parse_quote!(std::num::NonZeroU8),
            Self::NonZeroU64 => parse_quote!(std::num::NonZeroU64),
            Self::NonZeroUsize => parse_quote!(std::num::NonZeroUsize),
            Self::I32 => parse_quote!(i32),
        }
    }
}

impl HasRustPath for RsFloat {
    fn as_rust_type(&self) -> Type {
        match self {
            Self::F32 => parse_quote!(f32),
            // Self::F64 => parse_quote!(f64),
        }
    }
}

impl IsArgType for GetMethod {
    const TYPENAME: &str = "vartype";
    const ARGTYPE: &str = "ivar";

    fn readonly() -> Option<bool> {
        Some(true)
    }
}

impl IsArgType for GetSetMethods {
    const TYPENAME: &str = "vartype";
    const ARGTYPE: &str = "ivar";

    fn readonly() -> Option<bool> {
        Some(false)
    }
}

impl IsArgType for NoMethods {
    const TYPENAME: &str = "type";
    const ARGTYPE: &str = "param";

    fn readonly() -> Option<bool> {
        None
    }
}

impl<T> IsDocArg for DocArg<T> {
    fn argname(&self) -> &str {
        self.argname.as_str()
    }

    fn pytype(&self) -> &ArgPyType {
        &self.pytype
    }

    // fn desc(&self) -> &str {
    //     self.desc.as_str()
    // }

    fn default(&self) -> Option<&DocDefault> {
        self.default.as_ref()
    }

    fn fun_arg(&self) -> TokenStream2 {
        let n = format_ident!("{}", &self.argname);
        let t = &self.pytype.as_rust_type();
        quote!(#n: #t)
    }

    fn ident(&self) -> Ident {
        format_ident!("{}", &self.argname)
    }

    fn ident_into(&self) -> TokenStream2 {
        let n = self.ident();
        if unwrap_generic("Option", unwrap_type_as_path(&self.pytype.as_rust_type())).1 {
            quote! {#n.map(Into::into)}
        } else {
            quote! {#n.into()}
        }
    }

    fn record_into(&self) -> TokenStream2 {
        let n = self.ident();
        if unwrap_generic("Option", unwrap_type_as_path(&self.pytype.as_rust_type())).1 {
            quote! {#n: #n.map(Into::into)}
        } else {
            quote! {#n: #n.into()}
        }
    }

    fn arg_stub(&self) -> String {
        let n = &self.argname;
        let t = self.pytype.stub_type();
        if let Some(def) = self.default.as_ref() {
            format!("{n}: {t} = {}", def.as_value(&self.pytype).0)
        } else {
            format!("{n}: {t}")
        }
    }
}

impl IsDocArg for AnyDocArg {
    fn argname(&self) -> &str {
        match self {
            Self::RWIvar(x) => x.argname(),
            Self::ROIvar(x) => x.argname(),
            Self::Param(x) => x.argname(),
        }
    }

    fn pytype(&self) -> &ArgPyType {
        match self {
            Self::RWIvar(x) => x.pytype(),
            Self::ROIvar(x) => x.pytype(),
            Self::Param(x) => x.pytype(),
        }
    }

    // fn desc(&self) -> &str {
    //     match self {
    //         Self::RWIvar(x) => x.desc(),
    //         Self::ROIvar(x) => x.desc(),
    //         Self::Param(x) => x.desc(),
    //     }
    // }

    fn default(&self) -> Option<&DocDefault> {
        match self {
            Self::RWIvar(x) => x.default(),
            Self::ROIvar(x) => x.default(),
            Self::Param(x) => x.default(),
        }
    }

    fn fun_arg(&self) -> TokenStream2 {
        match self {
            Self::RWIvar(x) => x.fun_arg(),
            Self::ROIvar(x) => x.fun_arg(),
            Self::Param(x) => x.fun_arg(),
        }
    }

    fn ident(&self) -> Ident {
        match self {
            Self::RWIvar(x) => x.ident(),
            Self::ROIvar(x) => x.ident(),
            Self::Param(x) => x.ident(),
        }
    }

    fn ident_into(&self) -> TokenStream2 {
        match self {
            Self::RWIvar(x) => x.ident_into(),
            Self::ROIvar(x) => x.ident_into(),
            Self::Param(x) => x.ident_into(),
        }
    }

    fn record_into(&self) -> TokenStream2 {
        match self {
            Self::RWIvar(x) => x.record_into(),
            Self::ROIvar(x) => x.record_into(),
            Self::Param(x) => x.record_into(),
        }
    }

    fn arg_stub(&self) -> String {
        match self {
            Self::RWIvar(x) => x.arg_stub(),
            Self::ROIvar(x) => x.arg_stub(),
            Self::Param(x) => x.arg_stub(),
        }
    }
}

impl AnyDocArg {
    fn attribute_stub(&self) -> Vec<String> {
        match self {
            Self::RWIvar(x) => vec![x.attribute_stub()],
            Self::ROIvar(x) => x.property_stub(),
            Self::Param(_) => vec![],
        }
    }
}

impl<R: Clone> AsPyAtom<R> for PyType<R> {
    fn as_atom(&self) -> PyAtom<R> {
        match self {
            Self::Bool(_) => PyAtom::Bool,
            Self::Bytes(_) => PyAtom::Bytes,
            Self::Str(_) => PyAtom::Str,
            Self::Int(_) => PyAtom::Int,
            Self::Float(_) => PyAtom::Float,
            Self::Decimal(_) => PyAtom::Decimal,
            Self::Date(_) => PyAtom::Date,
            Self::Time(_) => PyAtom::Time,
            Self::Datetime(_) => PyAtom::Datetime,
            Self::StrLiteral(x) => PyAtom::StrLiteral(x.clone()),
            Self::IntLiteral(x) => PyAtom::IntLiteral(x.clone()),
            Self::PyClass(x) => PyAtom::PyClass(x.clone()),
            Self::PyAlias(x) => PyAtom::PyAlias((**x).clone()),
            Self::List(x) => x.as_atom(),
            Self::Dict(x) => x.as_atom(),
            Self::Option(x) => x.as_atom(),
            Self::Tuple(x) => x.as_atom(),
            Self::Union(x) => x.as_atom(),
            Self::Dummy => panic!("Dummy type cannot be atomized"),
        }
    }
}

impl<R: Clone> AsPyAtom<R> for PyList<R> {
    fn as_atom(&self) -> PyAtom<R> {
        PyAtom::List(self.inner.as_atom().into())
    }
}

impl<R: Clone> AsPyAtom<R> for PyDict<R> {
    fn as_atom(&self) -> PyAtom<R> {
        PyAtom::Dict(self.key.as_atom().into(), self.value.as_atom().into())
    }
}

impl<R: Clone> AsPyAtom<R> for PyOpt<R> {
    fn as_atom(&self) -> PyAtom<R> {
        PyAtom::Union(self.inner.as_atom().into(), PyAtom::None.into(), vec![])
    }
}

impl<R: Clone> AsPyAtom<R> for PyTuple<R> {
    fn as_atom(&self) -> PyAtom<R> {
        PyAtom::Tuple(self.inner.iter().map(AsPyAtom::as_atom).collect())
    }
}

impl<R: Clone> AsPyAtom<R> for PyUnion<R> {
    fn as_atom(&self) -> PyAtom<R> {
        let x0 = self.head0.as_atom();
        let x1 = self.head1.as_atom();
        let xs = self.tail.iter().map(AsPyAtom::as_atom).collect();
        PyAtom::Union(x0.into(), x1.into(), xs)
    }
}

impl<T> DocArg<T> {
    fn quoted_methods(&self) -> TokenStream2
    where
        T: IsMethods,
    {
        self.methods.quoted_methods()
    }

    fn def(self, def: DocDefault) -> Self {
        Self::new(
            self.argname,
            self.pytype,
            self.desc,
            Some(def),
            self.methods,
        )
    }

    fn def_auto(self) -> Self {
        self.def(DocDefault::Auto)
    }

    fn def_str(self, s: impl fmt::Display) -> Self {
        self.def(DocDefault::Str(s.to_string()))
    }

    fn def_int(self, i: usize) -> Self {
        self.def(DocDefault::Int(i))
    }

    fn def_auto_if(self, test: bool) -> Self {
        if test { self.def_auto() } else { self }
    }
}

impl GetMethod {
    fn from_pytype(
        name: &str,
        pytype: &ArgPyType,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        let get = format_ident!("{name}");
        let ret = pytype.as_rust_type();
        let body = f(&get, pytype);
        Self(quote! {
            fn #get(&self) -> #ret {
                #body
            }
        })
    }
}

impl GetSetMethods {
    fn from_pytype(
        name: &str,
        pytype: &ArgPyType,
        fallible: bool,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        g: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        let i = format_ident!("{name}");
        let set = format_ident!("set_{name}");
        let ret = pytype.as_rust_type();
        let get_body = f(&i, pytype);
        let set_body = g(&i, pytype);
        let success = if fallible {
            quote!(PyResult<()>)
        } else {
            quote!(())
        };
        Self::new(
            quote! {
                fn #i(&self) -> #ret {
                    #get_body
                }
            },
            quote! {
                fn #set(&mut self, #i: #ret) -> #success {
                    #set_body
                }
            },
        )
    }
}

impl<T> DocReturn<T> {
    fn new(rtype: impl Into<T>) -> Self {
        Self {
            rtype: rtype.into(),
            desc: None,
            exceptions: vec![],
        }
    }

    fn desc(self, desc: impl fmt::Display) -> Self {
        Self {
            desc: Some(desc.to_string()),
            ..self
        }
    }

    fn exc(self, exceptions: impl IntoIterator<Item = impl Into<ReturnPyException>>) -> Self {
        Self {
            exceptions: exceptions.into_iter().map(Into::into).collect(),
            ..self
        }
    }
}

impl DocReturn<PyType<()>> {
    fn stub_type(&self) -> String {
        self.rtype.stub_type()
    }
}

impl From<PyException> for ArgPyException {
    fn from(value: PyException) -> Self {
        Self::new(value, ExcNameMod::default())
    }
}

impl From<PyException> for () {
    fn from(_: PyException) {}
}

impl ExcNameMod {
    fn add_field(self, f: usize) -> Self {
        Self::Field(NEVec::new(f), self.into())
    }

    fn add_list(self) -> Self {
        Self::List(self.into())
    }

    fn add_dict_key(self) -> Self {
        Self::DictKey(self.into())
    }

    fn add_dict_val(self) -> Self {
        Self::DictVal(self.into())
    }

    fn fmt(&self, s: &str) -> String {
        match self {
            Self::NoMod => s.to_owned(),
            Self::Field(fs, i) => {
                let xs: Vec<_> = fs.into_iter().map(|x| x.checked_add(1).unwrap()).collect();
                let x = fmt_comma_sep_list(&xs[..], "or");
                format!("field {x} in {}", i.fmt(s))
            }
            Self::List(i) => format!("any in {}", i.fmt(s)),
            Self::DictKey(i) => format!("dict key in {}", i.fmt(s)),
            Self::DictVal(i) => format!("dict value in {}", i.fmt(s)),
        }
    }

    fn merge(xs: impl IntoIterator<Item = Self>) -> Vec<Self> {
        // group by top-level types taking field number into account
        let mut has_nomod = false;
        let mut field_trees = vec![];
        let mut list_trees = vec![];
        let mut dict_key_trees = vec![];
        let mut dict_val_trees = vec![];
        for x in xs {
            match x {
                Self::Field(f, t) => field_trees.push((f.into_nonempty_iter().next().0, *t)),
                Self::List(t) => list_trees.push(*t),
                Self::DictKey(t) => dict_key_trees.push(*t),
                Self::DictVal(t) => dict_val_trees.push(*t),
                Self::NoMod => has_nomod = true,
            }
        }

        // if we only have leaves, return early to avoid recursion
        if field_trees.is_empty()
            && list_trees.is_empty()
            && dict_key_trees.is_empty()
            && dict_val_trees.is_empty()
        {
            return has_nomod.then_some(Self::NoMod).into_iter().collect();
        }

        // split trees apart by field number, and group everything underneath
        let mut grouped_field_trees = vec![];

        for (i, ys) in field_trees.into_iter().into_group_map() {
            grouped_field_trees.extend(Self::merge(ys).into_iter().map(|x| (x, i)));
        }

        // now group field by the underlying tree and collect indices
        let grouped_field_trees_ = grouped_field_trees
            .into_iter()
            .into_group_map()
            .into_iter()
            .map(|(tree, fs)| {
                // TODO this could probably be cleaned up
                let fs_ = NEVec::try_from_vec(fs.into_iter().sorted().collect()).unwrap();
                Self::Field(fs_, tree.into())
            });

        // the others are easy, just recurse and collect
        let list_trees_ = Self::merge(list_trees)
            .into_iter()
            .map(Box::new)
            .map(Self::List);
        let dict_key_trees_ = Self::merge(dict_key_trees)
            .into_iter()
            .map(Box::new)
            .map(Self::DictKey);
        let dict_val_trees_ = Self::merge(dict_val_trees)
            .into_iter()
            .map(Box::new)
            .map(Self::DictVal);

        // glue everything together
        has_nomod
            .then_some(Self::NoMod)
            .into_iter()
            .chain(grouped_field_trees_)
            .chain(list_trees_)
            .chain(dict_key_trees_)
            .chain(dict_val_trees_)
            .sorted()
            .collect()
    }
}

impl ArgPyException {
    fn map_mod<F>(self, f: F) -> Self
    where
        F: FnOnce(ExcNameMod) -> ExcNameMod,
    {
        Self::new(self.inner, f(self.argmod))
    }

    fn into_named(self, name: impl Into<String>) -> NamedPyException {
        NamedPyException {
            inner: self,
            names: NEVec::new(name.into()),
        }
    }
}

impl PyException {
    fn new(pyname: impl fmt::Display) -> Self {
        Self {
            pyname: pyname.to_string(),
            desc: None,
        }
    }

    fn new_value() -> Self {
        Self::new("ValueError")
    }

    fn new_key() -> Self {
        Self::new("KeyError")
    }

    fn new_index() -> Self {
        Self::new("IndexError")
    }

    fn new_overflow() -> Self {
        Self::new("OverflowError")
    }

    fn new_segment_overflow(version: Option<Version>) -> Self {
        let overflow_desc = match version {
            None => format!(
                "If {TEXT} (all versions), {DATA} (2.0 only), or {ANALYSIS} \
                 (2.0 only) end offset is greater than 99,999,999 bytes"
            ),
            Some(Version::FCS2_0) => format!(
                "If {TEXT}, {DATA}, or {ANALYSIS} end offset \
                 is greater than 99,999,999 bytes"
            ),
            Some(_) => format!("If {TEXT} ending offset is greater than 99,999,999 bytes"),
        };
        Self::new_overflow().desc(overflow_desc)
    }

    fn new_other_overflow() -> Self {
        let d = format!(
            "If any {OTHER} end offsets are greater than \
             99,999,999 and {big_other} is {FALSE}",
            big_other = arg!(ta::BIG_OTHER)
        );
        Self::new_overflow().desc(d)
    }

    fn new_data_loss() -> Self {
        Self::new_pyreflow(PyreflowError::DataLoss).desc(format!(
            "If any values in {DATA} segment need to be truncated to \
             fit layout data_schema"
        ))
    }

    fn new_pyreflow(p: PyreflowError) -> Self {
        Self::new(format!("~pyreflow.{p}"))
    }

    fn new_invalid_keyword() -> Self {
        Self::new_pyreflow(PyreflowError::InvalidKeywordValue)
    }

    fn new_config() -> Self {
        Self::new_pyreflow(PyreflowError::Config)
    }

    fn new_extra() -> Self {
        Self::new_pyreflow(PyreflowError::ExtraKeyword)
            .desc("If any standard keys are unused and not dropped by some other option")
    }

    fn new_parse_keyval() -> Self {
        Self::new_pyreflow(PyreflowError::ParseKeywordValue)
            .desc("If any keyword values could not be read from their string encoding")
    }

    fn new_event_data() -> Self {
        Self::new_pyreflow(PyreflowError::EventData)
            .desc(format!("If values in {DATA} cannot be read"))
    }

    // fn new_existing() -> Self {
    //     Self::new_pyreflow(PyreflowError::Relational).desc(
    //         "If keywords are set which refer to measurements and would be \
    //          invalidated if measurements were removed",
    //     )
    // }

    fn desc(self, desc: impl fmt::Display) -> Self {
        Self {
            desc: Some(desc.to_string()),
            ..self
        }
    }
}

impl NamedPyException {
    // TODO keep arg order when sorting names
    fn merge(xs: impl IntoIterator<Item = Self>) -> Vec<Self> {
        xs.into_iter()
            .map(|x| {
                (
                    (x.names.into_nonempty_iter().next().0, x.inner.inner),
                    x.inner.argmod,
                )
            })
            .into_group_map()
            .into_iter()
            .flat_map(|((name, exc), argmod)| {
                ExcNameMod::merge(argmod)
                    .into_iter()
                    .sorted()
                    .map(|a| ((a, exc.clone()), name.clone()))
                    .collect::<Vec<_>>()
            })
            .into_group_map()
            .into_iter()
            .sorted()
            .map(|((argmod, exc), names)| {
                Self::new(
                    // TODO this could probably be cleaned up
                    NEVec::try_from_vec(names.into_iter().sorted().collect()).unwrap(),
                    ArgPyException::new(exc, argmod),
                )
            })
            .collect()
    }
}

impl<R: Clone + PartialEq + Eq + Hash> PyAtom<R> {
    fn flatten_unions(self) -> Self {
        fn go<Q: Clone + PartialEq + Eq + Hash>(x: PyAtom<Q>) -> NEVec<PyAtom<Q>> {
            match x {
                PyAtom::Union(x0, x1, xs) => {
                    let mut ys = go(*x0);
                    ys.extend(go(*x1));
                    ys.extend(xs.into_iter().flat_map(go));
                    ys
                }
                y => NEVec::new(y.flatten_unions()),
            }
        }
        match self {
            Self::Union(x0, x1, xs) => {
                let mut hasnone = false;
                let mut ys: Vec<_> = go(*x0)
                    .into_iter()
                    .chain(go(*x1))
                    .chain(xs.into_iter().flat_map(go))
                    .filter(|x| {
                        if x == &Self::None {
                            hasnone = true;
                            false
                        } else {
                            true
                        }
                    })
                    .unique()
                    .collect();
                if hasnone {
                    ys.push(Self::None);
                }
                let mut zs = ys.into_iter();
                // ASSUME this won't fail because if we have all Nones then
                // another None should be added
                let n0 = zs.next().unwrap();
                let n1 = zs.next().expect("Tried to flatten union of all 'None'");
                let ns = zs.collect();
                Self::Union(n0.into(), n1.into(), ns)
            }
            Self::List(x) => Self::List(x.flatten_unions().into()),
            Self::Dict(k, v) => Self::Dict(k.flatten_unions().into(), v.flatten_unions().into()),
            Self::Tuple(xs) => Self::Tuple(xs.into_iter().map(Self::flatten_unions).collect()),
            x => x,
        }
    }

    fn stub_type(&self) -> String {
        match self {
            // make primitive types as-is
            Self::Bool => "bool".into(),
            Self::Bytes => "bytes".into(),
            Self::Str => "str".into(),
            Self::Int => "int".into(),
            Self::Float => "float".into(),
            Self::None => "None".into(),
            // make compound types as-is
            Self::List(inner) => format!("list[{}]", inner.stub_type()),
            Self::Dict(key, value) => format!("dict[{}, {}]", key.stub_type(), value.stub_type()),
            Self::Tuple(inner) => {
                if inner.is_empty() {
                    "tuple[()]".into()
                } else {
                    format!("tuple[{}]", inner.iter().map(Self::stub_type).join(","))
                }
            }
            Self::Union(first, second, rest) => [first.as_ref(), second.as_ref()]
                .into_iter()
                .chain(rest)
                .map(Self::stub_type)
                .join(" | "),
            // ASSUME "Literal" will be imported from typing
            Self::StrLiteral(inner) => {
                format!(
                    "Literal[{}]",
                    once(&inner.head)
                        .chain(&inner.tail)
                        .map(|s| format!("\"{s}\""))
                        .join(",")
                )
            }
            Self::IntLiteral(inner) => {
                format!(
                    "Literal[{}]",
                    once(&inner.head).chain(&inner.tail).join(",")
                )
            }
            // ASSUME these next for types will be imported verbatim so that
            // the identifiers will be defined in the final stub
            Self::Decimal => "Decimal".into(),
            Self::Date => "date".into(),
            Self::Time => "time".into(),
            Self::Datetime => "datetime".into(),
            Self::PyClass(inner) => inner.stubpath.iter().chain(once(&inner.pyname)).join("."),
            Self::PyAlias(inner) => {
                let base = inner.stubpath.iter().chain(once(&inner.pyname)).join(".");
                if inner.generics.is_empty() {
                    base
                } else {
                    let gs = inner.generics.iter().map(PyType::stub_type).join(",");
                    format!("{base}[{gs}]")
                }
            }
        }
    }
}

impl<R> From<RsInt> for PyInt<R> {
    fn from(rs: RsInt) -> Self {
        Self::new(rs, None, None)
    }
}

impl<R> From<RsFloat> for PyFloat<R> {
    fn from(rs: RsFloat) -> Self {
        Self::new(rs, None, None)
    }
}

macro_rules! impl_py_prim_default {
    ($t:ident) => {
        impl<E> $t<E> {
            fn default() -> Self {
                Self::new(None, None)
            }
        }
    };
}

impl_py_prim_default!(PyStr);
impl_py_prim_default!(PyBool);
impl_py_prim_default!(PyBytes);
impl_py_prim_default!(PyDecimal);
impl_py_prim_default!(PyDate);
impl_py_prim_default!(PyTime);
impl_py_prim_default!(PyDatetime);

macro_rules! impl_py_prim_rstype {
    () => {
        fn rstype(self, rstype: Path) -> Self {
            Self::new(Some(rstype), self.exc)
        }
    };
}

macro_rules! impl_py_prim_exc {
    () => {
        fn exc(self, exc: impl Into<E>) -> Self {
            Self::new(self.rstype, Some(exc.into()))
        }
    };
}

macro_rules! impl_py_prim_doc_default {
    ($py:expr, $rs:path) => {
        fn doc_text_default(&self) -> String  {
            $py
        }

        fn doc_rs_default(&self) -> TokenStream2 {
            self.rstype
                .as_ref()
                .map_or(quote!($rs::default()), |y| quote!(#y::default()))
        }
    };
}

macro_rules! impl_py_prim_map_exc {
    ($t:ident) => {
        fn map_exc<F: FnOnce(E) -> E1, E1>(self, f: F) -> $t<E1> {
            $t::new(self.rstype, self.exc.map(f))
        }
    };
}

macro_rules! impl_py_num_defaults {
    ($py:expr) => {
        fn doc_text_default(&self) -> String {
            $py
        }

        fn doc_rs_default(&self) -> TokenStream2 {
            let rt = self.rs.as_rust_type();
            self.rstype
                .as_ref()
                .map_or(quote!(#rt::default()), |y| {
                    let z = path_strip_args(y.clone());
                    quote!(#z::default())
                })
        }
    };
}

impl<E> PyInt<E> {
    fn rstype(self, rstype: Path) -> Self {
        Self::new(self.rs, Some(rstype), self.exc)
    }

    fn exc(self, exc: impl Into<E>) -> Self {
        Self::new(self.rs, self.rstype, Some(exc.into()))
    }

    fn no_exc(self) -> Self {
        Self::new(self.rs, self.rstype, None)
    }

    fn map_exc<F, E1>(self, f: F) -> PyInt<E1>
    where
        F: FnOnce(E) -> E1,
    {
        PyInt::new(self.rs, self.rstype, self.exc.map(f))
    }

    impl_py_num_defaults!("0".into());
}

impl<E: From<PyException>> PyInt<E> {
    fn new_nextdata() -> Self {
        let p = keyword_path("Nextdata");
        Self::new_int(RsInt::U64).rstype(p)
    }

    fn new_abs_offset() -> Self {
        let p = parse_quote!(fireflow_types::offset::AbsoluteOffset);
        Self::new_int(RsInt::U64).rstype(p)
    }

    fn new_nbytes() -> Self {
        let p = parse_quote!(fireflow_types::offset::NBytes);
        Self::new_int(RsInt::U64).rstype(p)
    }

    fn new_nonzero_nbytes() -> Self {
        let p = parse_quote!(fireflow_types::offset::NonZeroNBytes);
        Self::new_int(RsInt::NonZeroU64).rstype(p)
    }

    fn new_dataset_offset() -> Self {
        let p = parse_quote!(fireflow_core::types::read_state::DatasetOffset);
        Self::new_int(RsInt::U64).rstype(p).no_exc()
    }

    fn new_gate_index() -> Self {
        let p = parse_quote!(fireflow_types::index::GateIndex);
        Self::new_nonzero_usize().rstype(p).no_exc()
    }

    fn new_prefixed_meas_index() -> Self {
        let p = parse_quote!(fireflow_core::text::keywords::PrefixedMeasIndex);
        Self::new_nonzero_usize().rstype(p).no_exc()
    }

    fn new_u32() -> Self {
        Self::new_int(RsInt::U32)
    }

    fn new_nonzero_usize() -> Self {
        Self::new_int(RsInt::NonZeroUsize)
    }

    fn new_usize() -> Self {
        Self::new_int(RsInt::Usize)
    }

    fn new_int(intkind: RsInt) -> Self {
        Self::from(intkind)
    }

    fn new_other_width() -> Self {
        let path = parse_quote!(fireflow_types::other_width::OtherWidth);
        let d = format!(
            "if {ARG_TOKEN} is less than {min} and greater than {max}",
            min = code("8"),
            max = code("20")
        );
        let e = PyException::new_config().desc(d);
        Self::new_int(RsInt::NonZeroU8).rstype(path).exc(e)
    }
}

impl<E> PyFloat<E> {
    fn rstype(self, rstype: Path) -> Self {
        Self::new(self.rs, Some(rstype), self.exc)
    }

    fn exc(self, exc: impl Into<E>) -> Self {
        Self::new(self.rs, self.rstype, Some(exc.into()))
    }

    fn map_exc<F, E1>(self, f: F) -> PyFloat<E1>
    where
        F: FnOnce(E) -> E1,
    {
        PyFloat::new(self.rs, self.rstype, self.exc.map(f))
    }

    impl_py_num_defaults!("0.0".into());
}

impl<E: From<PyException>> PyFloat<E> {
    fn new_non_negative_float() -> Self {
        let d = format!("if {ARG_TOKEN} is negative, {NAN}, {INF}, or {NEG_INF}");
        let e = PyException::new_invalid_keyword().desc(d);
        Self::from(RsFloat::F32).exc(e)
    }

    fn new_positive_float() -> Self {
        let d = format!(
            "if {ARG_TOKEN} is negative, {zero}, {NAN}, {INF}, or {NEG_INF}",
            zero = code("0.0")
        );
        let e = PyException::new_invalid_keyword().desc(d);
        Self::from(RsFloat::F32).exc(e)
    }

    fn new_text_range() -> Self {
        let path = keyword_path("TextRange");
        Self::from(RsFloat::F32).rstype(path)
    }

    fn new_gate_range() -> Self {
        let path = keyword_path("GateRange");
        Self::from(RsFloat::F32).rstype(path)
    }
}

impl<E> PyStr<E> {
    impl_py_prim_rstype!();
    impl_py_prim_exc!();
    impl_py_prim_doc_default!("\"\"".into(), String);
    impl_py_prim_map_exc!(PyStr);
}

impl<E: From<PyException>> PyStr<E> {
    fn new_regexp() -> Self {
        let desc = format!(
            "if {ARG_TOKEN} is not a valid regular expression \
             as described in {REGEXP_REF}"
        );
        let exc = PyException::new_config().desc(desc);
        Self::default().exc(exc)
    }

    fn new_meas_or_gate_index() -> Self {
        let path = parse_quote!(fireflow_core::text::keywords::MeasOrGateIndex);
        let d = format!(
            "if {ARG_TOKEN} is not like {px} or {gx} \
             where {x} is an integer one or greater",
            px = code("P<X>"),
            gx = code("P<X>"),
            x = code("X"),
        );
        let e = PyException::new_pyreflow(PyreflowError::ParseKeywordValue).desc(d);
        Self::default().rstype(path).exc(e)
    }

    fn new_ne_str_inner(path: Path) -> Self {
        let d = format!("if {ARG_TOKEN} is empty");
        let e = PyException::new_invalid_keyword().desc(d);
        Self::default().rstype(path).exc(e)
    }

    fn new_time_pattern() -> Self {
        let exc_desc = format!(
            "if {ARG_TOKEN} does not have specifiers for hours, minutes, \
             seconds, and optionally sub-seconds (where {b60} and {b100} \
             correspond to {TIMEPATTERN_NAME3_0} and {TIMEPATTERN_NAME3_1} \
             respectively) as outlined in {CHRONO_REF}",
            b60 = code_str(tc::BASE60_SECOND_SPEC),
            b100 = code_str(tc::BASE100_SECOND_SPEC),
        );
        let exc = PyException::new_config().desc(exc_desc);
        let path = parse_quote!(fireflow_types::timepattern::TimePattern);
        Self::default().rstype(path).exc(exc)
    }

    fn new_date_pattern() -> Self {
        let path = parse_quote!(fireflow_types::datepattern::DatePattern);
        let desc = format!(
            "if {ARG_TOKEN} does not have year, month, and day specifiers \
             as outlined in {CHRONO_REF}"
        );
        let exc = PyException::new_config().desc(desc);
        Self::default().rstype(path).exc(exc)
    }
}

impl<E> PyBool<E> {
    impl_py_prim_rstype!();
    impl_py_prim_doc_default!("False".into(), bool);
    impl_py_prim_map_exc!(PyBool);
}

impl<E> PyBytes<E> {
    // impl_py_prim_rstype!();
    impl_py_prim_doc_default!("b\"\"".into(), Vec);
    impl_py_prim_map_exc!(PyBytes);
}

impl<E: From<PyException>> PyBytes<E> {}

impl<E> PyDecimal<E> {
    impl_py_prim_doc_default!("0".into(), bigdecimal::BigDecimal);
    impl_py_prim_map_exc!(PyDecimal);
}

impl<E> PyDate<E> {
    impl_py_prim_map_exc!(PyDate);
}

impl<E> PyTime<E> {
    impl_py_prim_map_exc!(PyTime);
}

impl<E> PyDatetime<E> {
    impl_py_prim_rstype!();
    impl_py_prim_map_exc!(PyDatetime);
}

impl<E> PyDict<E> {
    fn new1(key: impl Into<PyType<E>>, value: impl Into<PyType<E>>) -> Self {
        Self::new(key.into(), value.into(), None, None)
    }

    fn new_dummy() -> Self {
        Self::new1(PyType::Dummy, PyType::Dummy)
    }

    // fn rstype(self, rstype: Path) -> Self {
    //     Self::new(self.key, self.value, Some(rstype), self.exc)
    // }

    impl_py_prim_doc_default!("{}".into(), hashbrown::HashMap);

    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyDict<E1> {
        PyDict::new(
            self.key.map_exc(f.clone()),
            self.value.map_exc(f.clone()),
            self.rstype,
            self.exc.map(f),
        )
    }
}

impl<E: From<PyException>> PyDict<E> {
    fn new_keywords() -> Self {
        Self::new1(PyAlias::new_ne_str(), PyAlias::new_ne_str())
    }
}

impl<E> PyList<E> {
    fn new1(inner: impl Into<PyType<E>>) -> Self {
        Self::new(inner, None, None)
    }

    fn new_dummy() -> Self {
        Self::new1(PyType::Dummy)
    }

    // fn exc(self, exc: impl Into<E>) -> Self {
    //     Self::new(self.inner, self.rstype, Some(exc.into()))
    // }

    fn rstype(self, rstype: Path) -> Self {
        Self::new(self.inner, Some(rstype), self.exc)
    }

    impl_py_prim_doc_default!("[]".into(), Vec);

    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyList<E1> {
        PyList::new(self.inner.map_exc(f.clone()), self.rstype, self.exc.map(f))
    }
}

impl<E: From<PyException>> PyList<E> {
    fn new_non_empty(inner: impl Into<PyType<E>>, inner_path: Option<&Path>) -> Self {
        let nonempty = quote!(nonempty::NEVec);
        let d = format!("if {ARG_TOKEN} is empty");
        let e = PyException::new_invalid_keyword().desc(d);
        let path: Option<Path> = inner_path.map(|p| parse_quote!(#nonempty<#p>));
        Self::new(inner, path, Some(e.into()))
    }

    fn new_others() -> Self {
        let path: Path = parse_quote!(fireflow_core::core::Others);
        Self::new(PyAlias::new_other(), path, None)
    }

    fn new_vertices() -> Self {
        let inner_path = keyword_path("Vertex");
        let inner = PyTuple::new1(PyDecimal::default()).add(PyDecimal::default());
        Self::new_non_empty(inner, Some(&inner_path))
    }

    fn new_overrange_columns() -> Self {
        let path = parse_quote!(fireflow_core::data::OverrangeColumnResult);
        Self::new1(PyOpt::new1(
            PyTuple::new1(RsInt::Usize)
                .add(PyOpt::new1(PyDecimal::default()))
                .add(PyOpt::new1(RsInt::U64))
                .add(PyBool::default())
                .rstype(path),
        ))
    }

    fn new_byteord() -> Self {
        let path = keyword_path("ByteOrd2_0");
        Self::new1(RsInt::U32).rstype(path)
    }
}

impl<T> FromIterator<T> for PyLiteral<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut it = iter.into_iter();
        let head = it.next().expect("Literal cannot be empty");
        Self::new(head, it.collect(), None, None)
    }
}

impl<T> PyLiteral<T> {
    // fn new1(head: T) -> Self {
    //     Self::new(head, vec![], None, None)
    // }

    fn new_with_path(xs: impl IntoIterator<Item = T>, rstype: Path) -> Self {
        xs.into_iter().collect::<Self>().rstype(rstype)
    }

    fn rstype(mut self, rstype: Path) -> Self {
        self.rstype = Some(rstype);
        self
    }

    // fn default_index(mut self, i: usize) -> Self {
    //     self.default_index = Some(i);
    //     self
    // }

    fn fmt_with<F>(&self, f: &mut fmt::Formatter<'_>, inner_fmt: F) -> Result<(), fmt::Error>
    where
        F: FnMut(&T) -> String,
    {
        write!(
            f,
            ":obj:`~typing.Literal`\\ [{}]",
            once(&self.head)
                .chain(self.tail.iter())
                .map(inner_fmt)
                .join(", ")
        )
    }

    fn doc_text_default_with<F>(&self, mut inner_fmt: F) -> String
    where
        F: FnMut(&T) -> String,
    {
        let x = if let Some(i) = self.default_index.as_ref()
            && *i > 0
        {
            &self.tail[(*i).checked_sub(1).unwrap()]
        } else {
            &self.head
        };
        inner_fmt(x)
    }

    fn doc_rs_default(&self) -> TokenStream2 {
        let rt = &self.rstype;
        quote!(#rt::default())
    }
}

impl PyStrLiteral {
    fn new_awh_feature() -> Self {
        let path = parse_quote!(fireflow_types::keywords::OpticalFeature);
        Self::new_with_path(tk::OpticalFeature::iter_str(), path)
    }
}

impl<E> PyOpt<E> {
    fn new1(x: impl Into<PyType<E>>) -> Self {
        Self::new(x, None, false)
    }

    fn new_dummy() -> Self {
        Self::new1(PyType::Dummy)
    }

    fn rstype(self, rstype: Path) -> Self {
        Self::new(self.inner, Some(rstype), self.default_from_inner)
    }

    fn default_from_inner(self) -> Self {
        Self::new(self.inner, self.rstype, true)
    }

    fn doc_text_default(&self) -> String {
        if self.default_from_inner {
            self.inner.doc_text_default()
        } else {
            "None".into()
        }
    }

    fn doc_rs_default(&self) -> TokenStream2 {
        if self.default_from_inner {
            match self.rstype.as_ref() {
                None => self.inner.doc_rs_default(),
                Some(rs) => quote!(#rs::default()),
            }
        } else {
            quote!(None)
        }
    }

    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyOpt<E1> {
        PyOpt::new(self.inner.map_exc(f), self.rstype, self.default_from_inner)
    }
}

impl<E: From<PyException>> PyOpt<E> {
    fn new_scale2_0() -> Self {
        let path: Path = parse_quote!(fireflow_core::meas::OpticalScale2_0);
        let d = format!("if {ARG_TOKEN} has log scale floats which are not both positive");
        let exc = PyException::new_invalid_keyword().desc(d);
        let inner = PyAlias::new_py(["typing"], "OpticalScale2_0")
            .exc(exc)
            .rstype(path.clone())
            .set_default(PyTuple::default());
        Self::new1(inner).rstype(path).default_from_inner()
    }
}

impl<E> Default for PyTuple<E> {
    fn default() -> Self {
        Self::new(vec![], None, None)
    }
}

impl<T, E> FromIterator<T> for PyTuple<E>
where
    T: Into<PyType<E>>,
{
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        Self::new(iter.into_iter().map(Into::into).collect(), None, None)
    }
}

impl<E> PyTuple<E> {
    fn new1(x: impl Into<PyType<E>>) -> Self {
        Self::new(vec![x.into()], None, None)
    }

    fn add(mut self, x: impl Into<PyType<E>>) -> Self {
        self.inner.push(x.into());
        self
    }

    fn rstype(self, rstype: Path) -> Self {
        Self::new(self.inner, Some(rstype), self.exc)
    }

    // fn exc(self, exc: impl Into<E>) -> Self {
    //     Self::new(self.inner, self.rstype, Some(exc.into()))
    // }

    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyTuple<E1> {
        PyTuple::new(
            self.inner
                .into_iter()
                .map(|x| x.map_exc(f.clone()))
                .collect(),
            self.rstype,
            self.exc.map(f),
        )
    }
}

impl<E: From<PyException>> PyTuple<E> {
    fn new_unigate() -> Self {
        [PyDecimal::default(), PyDecimal::default()]
            .into_iter()
            .collect::<Self>()
            .rstype(keyword_path("UniGate"))
    }
}

impl<T, E> FromIterator<T> for PyUnion<E>
where
    T: Into<PyType<E>>,
{
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut it = iter.into_iter();
        let x0 = it.next().expect("Union cannot be empty");
        let x1 = it.next().expect("Union must have at least 2 types");
        let xs = it.map(Into::into).collect();
        Self::new(x0, x1, xs, None, None)
    }
}

impl<E> PyUnion<E> {
    fn new2(x: impl Into<PyType<E>>, y: impl Into<PyType<E>>) -> Self {
        Self::new(x, y, vec![], None, None)
    }

    // fn add(mut self, x: impl Into<PyType<E>>) -> Self {
    //     self.tail.push(x.into());
    //     self
    // }

    fn rstype(mut self, rstype: Path) -> Self {
        self.rstype = Some(rstype);
        self
    }

    fn exc(self, exc: impl Into<E>) -> Self {
        Self::new(
            self.head0,
            self.head1,
            self.tail,
            self.rstype,
            Some(exc.into()),
        )
    }

    fn doc_rs_default(&self) -> TokenStream2 {
        let rt = &self.rstype;
        quote!(#rt::default())
    }

    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyUnion<E1> {
        PyUnion::new(
            self.head0.map_exc(f.clone()),
            self.head1.map_exc(f.clone()),
            self.tail
                .into_iter()
                .map(|x| x.map_exc(f.clone()))
                .collect(),
            self.rstype,
            self.exc.map(f),
        )
    }
}

impl<E: From<PyException>> PyUnion<E> {
    fn new_measurement(version: Version) -> Self {
        let element_path = element_path(version);
        Self::new2(
            PyClass::new_optical(version),
            PyClass::new_temporal(version),
        )
        .rstype(element_path)
    }

    fn new_measurement_with_scale(version: Version) -> Self {
        let scale = PyType::new_scale(version);
        let stype = scale.as_rust_type();
        let otype = pyoptical(version);
        let ttype = pytemporal(version);
        let element_path = quote!(fireflow_core::text::named_vec::Element);
        let path = parse_quote!(#element_path<#ttype, (#otype, #stype)>);
        Self::new2(
            PyClass::new_temporal(version),
            PyTuple::new1(PyClass::new_optical(version)).add(scale),
        )
        .rstype(path)
    }

    fn new_gate_scale() -> Self {
        let d = format!("if {ARG_TOKEN} has log scale floats which are not both positive");
        let exc = PyException::new_invalid_keyword().desc(d);
        Self::new2(
            PyTuple::default(),
            repeat_n(RsFloat::F32, 2).collect::<PyTuple<_>>(),
        )
        .rstype(keyword_path("GateScale"))
        .exc(exc)
    }

    fn new_anycoretext() -> Self {
        ALL_VERSIONS
            .into_iter()
            .map(PyClass::new_coretext)
            .collect::<Self>()
            .rstype(parse_quote!(PyAnyCoreTEXT))
    }

    fn new_anycoredataset() -> Self {
        ALL_VERSIONS
            .into_iter()
            .map(PyClass::new_coredataset)
            .collect::<Self>()
            .rstype(parse_quote!(PyAnyCoreDataset))
    }

    fn new_string_or_bytes() -> Self {
        let path = parse_quote!(fireflow_core::types::string_or_bytes::StringOrBytes);
        Self::new2(PyStr::default(), PyBytes::default()).rstype(path)
    }
}

impl<E> PyClass<E> {
    fn new1(pyname: impl fmt::Display) -> Self {
        Self::new(pyname.to_string(), vec![], vec![], None, None)
    }

    fn rstype(self, rstype: Path) -> Self {
        Self::new(self.pyname, self.docpath, self.stubpath, Some(rstype), None)
    }

    fn docpath(self, docpath: impl IntoIterator<Item = impl fmt::Display>) -> Self {
        Self::new(
            self.pyname,
            docpath
                .into_iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>(),
            self.stubpath,
            self.rstype,
            self.exc,
        )
    }

    // fn stubpath(self, stubpath: impl IntoIterator<Item = impl fmt::Display>) -> Self {
    //     Self::new(
    //         self.pyname,
    //         self.stubpath,
    //         stubpath
    //             .into_iter()
    //             .map(|s| s.to_string())
    //             .collect::<Vec<_>>(),
    //         self.rstype,
    //         self.exc,
    //     )
    // }

    fn new_py(
        docpath: impl IntoIterator<Item = impl fmt::Display>,
        name: impl fmt::Display,
    ) -> Self {
        let pyname = format_ident!("Py{name}");
        let ds = once("~pyreflow".into()).chain(docpath.into_iter().map(|x| x.to_string()));
        Self::new1(name).docpath(ds).rstype(parse_quote!(#pyname))
    }

    fn exc(self, e: impl Into<E>) -> Self {
        Self::new(
            self.pyname,
            self.docpath,
            self.stubpath,
            self.rstype,
            Some(e.into()),
        )
    }

    fn map_exc<F: FnOnce(E) -> E1, E1>(self, f: F) -> PyClass<E1> {
        PyClass::new(
            self.pyname,
            self.docpath,
            self.stubpath,
            self.rstype,
            self.exc.map(f),
        )
    }
}

impl<E: From<PyException>> PyClass<E> {
    fn new_optical(version: Version) -> Self {
        let n = format!("Optical{}", version.short_underscore());
        Self::new_py([""; 0], n)
    }

    fn new_temporal(version: Version) -> Self {
        let n = format!("Temporal{}", version.short_underscore());
        Self::new_py([""; 0], n)
    }

    fn new_dataframe(polars_type: bool) -> Self {
        let path = if polars_type {
            parse_quote!(pyo3_polars::PyDataFrame)
        } else {
            // ASSUME this is in scope
            parse_quote!(PyFCSDataFrame)
        };
        Self::new1("DataFrame").docpath(["~polars"]).rstype(path)
    }

    fn new_series() -> Self {
        // ASSUME this is in scope
        let path: Path = parse_quote!(PyAnyFCSColumn);
        Self::new1("Series").docpath(["~polars"]).rstype(path)
    }

    fn new_coretext(version: Version) -> Self {
        let v = version.short_underscore();
        Self::new_py([""; 0], format!("CoreTEXT{v}"))
    }

    fn new_coredataset(version: Version) -> Self {
        let v = version.short_underscore();
        Self::new_py([""; 0], format!("CoreDataset{v}"))
    }
}

impl<E> PyAlias<E> {
    fn new1(pyname: impl fmt::Display) -> Self {
        Self::new(pyname.to_string(), vec![], vec![], vec![], None, None, None)
    }

    fn new_py(
        modpath: impl IntoIterator<Item = impl fmt::Display>,
        name: impl fmt::Display,
    ) -> Self {
        let ds = once("~pyreflow".into()).chain(modpath.into_iter().map(|x| x.to_string()));
        // ASSUME the typing module in the pyi file will be called "pft"
        Self::new1(name).docpath(ds).stubpath(["pft"])
    }

    fn docpath(self, docpath: impl IntoIterator<Item = impl fmt::Display>) -> Self {
        Self::new(
            self.pyname,
            docpath
                .into_iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>(),
            self.stubpath,
            self.generics,
            self.rstype,
            self.default_pytype,
            self.exc,
        )
    }

    fn stubpath(self, stubpath: impl IntoIterator<Item = impl fmt::Display>) -> Self {
        Self::new(
            self.pyname,
            self.docpath,
            stubpath
                .into_iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>(),
            self.generics,
            self.rstype,
            self.default_pytype,
            self.exc,
        )
    }

    fn add_generics(mut self, generics: impl IntoIterator<Item = PyType<E>>) -> Self {
        self.generics = generics.into_iter().collect();
        self
    }

    fn rstype(self, rstype: Path) -> Self {
        Self::new(
            self.pyname,
            self.docpath,
            self.stubpath,
            self.generics,
            Some(rstype),
            self.default_pytype,
            None,
        )
    }

    fn exc(self, e: impl Into<E>) -> Self {
        Self::new(
            self.pyname,
            self.docpath,
            self.stubpath,
            self.generics,
            self.rstype,
            self.default_pytype,
            Some(e.into()),
        )
    }

    fn set_default(mut self, pt: impl Into<PyType<E>>) -> Self {
        self.default_pytype = Some(pt.into());
        self
    }

    fn rs_default(&self) -> TokenStream2 {
        let rt = self.as_rust_type();
        quote!(#rt::default())
    }

    fn doc_text_default(&self) -> String {
        if let Some(d) = self.default_pytype.as_ref() {
            d.doc_text_default()
        } else {
            panic!("{} must have default type to get default", self.pyname)
        }
    }

    fn doc_rs_default(&self) -> TokenStream2 {
        self.rs_default()
    }

    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyAlias<E1> {
        PyAlias::new(
            self.pyname,
            self.docpath,
            self.stubpath,
            self.generics
                .into_iter()
                .map(|p| p.map_exc(f.clone()))
                .collect(),
            self.rstype,
            self.default_pytype.map(|d| d.map_exc(f.clone())),
            self.exc.map(f),
        )
    }
}

impl<E: From<PyException>> PyAlias<E> {
    fn new_correction(seg: AnySegment, is_header: bool) -> Self {
        let path = seg.correction_path(is_header);
        let inner: PyTuple<_> = [RsInt::I32, RsInt::I32].into_iter().collect();
        Self::new_py(["typing"], "OffsetCorrection")
            .rstype(path)
            .set_default(inner)
    }

    fn new_optical_only_key() -> Self {
        let path = parse_quote!(fireflow_core::config::TemporalOpticalKeys);
        Self::new_py(["typing"], "OpticalOnlyKey").rstype(path)
    }

    fn new_tri_flag(name: &str) -> Self {
        let path = types_config_path(name);
        Self::new_py(["typing"], "TriFlag").rstype(path)
    }

    fn new_process_supp_text() -> Self {
        let path = types_config_path("ProcessSuppText");
        Self::new_py(["typing"], "ProcessSuppText").rstype(path)
    }

    fn new_version_override() -> Self {
        let path = types_config_path("VersionOverride");
        Self::new_py(["typing"], "VersionOverride").rstype(path)
    }

    fn new_selector(inner: impl Into<PyType<E>>) -> Self
    where
        PyType<E>: Clone,
    {
        let inner_pt = inner.into();
        let outer_path = quote!(fireflow_core::selector::Selector);
        let inner_path = inner_pt.as_rust_type();
        let path = parse_quote!(#outer_path::<#inner_path>);
        Self::new_py(["typing"], "Selector")
            .add_generics([inner_pt.clone()])
            .rstype(path)
            .set_default(inner_pt)
    }

    fn new_appendable_selector(inner: impl Into<PyType<E>>) -> Self
    where
        PyType<E>: Clone,
    {
        let inner_pt = inner.into();
        let outer_path = quote!(fireflow_core::selector::AppendableSelector);
        let inner_path = inner_pt.as_rust_type();
        let path = parse_quote!(#outer_path::<#inner_path>);
        Self::new_py(["typing"], "AppendableSelector")
            .add_generics([inner_pt.clone()])
            .rstype(path)
            .set_default(inner_pt)
    }

    fn new_scale3_0() -> Self {
        let path = parse_quote! {fireflow_core::meas::OpticalScale3_0};
        let d = format!("if {ARG_TOKEN} has log scale floats which are not both positive");
        let exc = PyException::new_invalid_keyword().desc(d);
        // TODO the linear gain should also be positive
        Self::new_py(["typing"], "OpticalScale3_0")
            .rstype(path)
            .exc(exc)
    }

    fn new_arg_bytes() -> Self {
        let bytes_path = parse_quote!(fireflow_core::text::byteord::ArgBytes);
        Self::new_py(["typing"], "ByteWidth").rstype(bytes_path)
    }

    fn new_datatype() -> Self {
        let path = parse_quote!(fireflow_core::text::keywords::AlphaNumType);
        Self::new_py(["typing"], "Datatype").rstype(path)
    }

    fn new_column_type() -> Self {
        let path = parse_quote!(fireflow_types::python::ColumnType);
        Self::new_py(["typing"], "AnyType").rstype(path)
    }

    fn new_variable_bitmask() -> Self {
        let path = parse_quote!(fireflow_core::data::VariableBitmask);
        Self::new_py(["typing"], "VariableBitmask").rstype(path)
    }

    fn new_mixed_range() -> Self {
        let path = parse_quote!(fireflow_core::data::MixedRange);
        Self::new_py(["typing"], "MixedRange").rstype(path)
    }

    fn new_any_range(version: Version) -> Self {
        match version {
            Version::FCS2_0 | Version::FCS3_0 => Self::new_full_range(),
            Version::FCS3_1 => Self::new_range_or_bitmask_range(),
            Version::FCS3_2 => Self::new_range_or_mixed_range(),
        }
    }

    fn new_full_range() -> Self {
        let path = parse_quote!(fireflow_core::data::FullRange);
        Self::new_py(["typing"], "Range").rstype(path)
    }

    fn new_range_or_bitmask_range() -> Self {
        let path = parse_quote!(fireflow_core::data::MaybeTypedVariableBitmask);
        Self::new_py(["typing"], "MaybeTypedVariableBitmask").rstype(path)
    }

    fn new_range_or_mixed_range() -> Self {
        let path = parse_quote!(fireflow_core::data::MaybeTypedMixedRange);
        Self::new_py(["typing"], "MaybeTypedMixedRange").rstype(path)
    }

    fn new_ascii_range_value() -> Self {
        let path = parse_quote!(fireflow_core::types::ascii_range::AsciiRangeValue);
        Self::new_py(["typing"], "IntRange").rstype(path)
    }

    fn new_delim_ascii_range() -> Self {
        let path = parse_quote!(fireflow_core::types::ascii_range::DelimAsciiRange);
        Self::new_py(["typing"], "IntRange").rstype(path)
    }

    fn new_full_int_range() -> Self {
        let path = parse_quote!(fireflow_core::data::FullIntRange);
        Self::new_py(["typing"], "IntRange").rstype(path)
    }

    fn new_shortname() -> Self {
        let path = parse_quote!(fireflow_core::types::shortname::Shortname);
        let d = format!(
            "if {ARG_TOKEN} is {blank} or contains commas",
            blank = code_str("")
        );
        let e = PyException::new_parse_keyval().desc(d);
        Self::new_py(["typing"], "Shortname").rstype(path).exc(e)
    }

    fn new_timestep() -> Self {
        let path = keyword_path("Timestep");
        Self::new_py(["typing"], "Timestep").rstype(path)
    }

    fn new_endian() -> Self {
        let path = parse_quote!(fireflow_core::text::byteord::Endian);
        Self::new_py(["typing"], "Endian").rstype(path)
    }

    fn new_py_byteord(nbytes: Option<usize>) -> Self {
        let (path, exc_desc) = if let Some(n) = nbytes {
            let sizedbyteord_path: Path = parse_quote!(PyByteOrder);
            // the weird colon is needed because we need the default rust
            // expression to go like "Type::<X>::default()"
            let p = parse_quote!(#sizedbyteord_path::<#n>);
            let d = format!(
                "if {ARG_TOKEN} is not {BYTEORD_LITTLE_STR}, {BYTEORD_BIG_STR}, \
                 or a list of all integers from 1 to {n} in any order"
            );
            (p, d)
        } else {
            let p = parse_quote!(fireflow_core::text::byteord::AnyByteOrder);
            let d = format!(
                "if {ARG_TOKEN} is not {BYTEORD_LITTLE_STR}, {BYTEORD_BIG_STR}, \
                 or a list of unique integers in any order"
            );
            (p, d)
        };
        let exc = PyException::new_invalid_keyword().desc(exc_desc);
        Self::new_py(["typing"], "ByteOrd").rstype(path).exc(exc)
    }

    fn new_float_range(nbytes: usize) -> Self {
        let i = format_ident!("F{:02}Range", nbytes.checked_mul(8).unwrap());
        let msg = format!(
            "if {ARG_TOKEN} is {NAN}, {INF}, {NEG_INF}, \
             or outside the bounds of a {}-bit float",
            nbytes.checked_mul(8).unwrap(),
        );
        let e = PyException::new_invalid_keyword().desc(msg);
        let path = parse_quote!(fireflow_core::data::#i);
        Self::new_py(["typing"], "FloatRange").rstype(path).exc(e)
    }

    fn new_std_keywords() -> Self {
        let path = parse_quote!(fireflow_core::api::StdKeywords);
        Self::new_py(["typing"], "StdKeywords")
            .rstype(path)
            .set_default(PyDict::new_dummy())
    }

    fn new_pnonstd_keywords() -> Self {
        let path: Path = parse_quote!(fireflow_core::api::PseudoNonStdKeywords);
        // TODO the :: here is awkward
        Self::new_py(["typing"], "PseudoNonStdKeywords")
            .rstype(path)
            .set_default(PyDict::new_dummy())
    }

    fn new_pstd_keywords() -> Self {
        let keypath: Path = parse_quote!(fireflow_types::keys::PseudoStdKey);
        let valpath: Path = parse_quote!(nonempty::NEString);
        // TODO the :: here is awkward
        Self::new_py(["typing"], "PseudoStdKeywords")
            .rstype(parse_quote!(hashbrown::HashMap::<#keypath, #valpath>))
            .set_default(PyDict::new_dummy())
    }

    fn new_nonstd_keywords() -> Self {
        let keypath: Path = parse_quote!(fireflow_types::keys::nonstd::NonStdKey);
        let valpath: Path = parse_quote!(nonempty::NEString);
        // TODO the :: here is awkward
        Self::new_py(["typing"], "NonStdKeywords")
            .rstype(parse_quote!(hashbrown::HashMap::<#keypath, #valpath>))
            .set_default(PyDict::new_dummy())
    }

    fn new_dropped_std_keywords() -> Self {
        let keypath: Path = parse_quote!(fireflow_types::keys::StdKey);
        let valpath: Path = parse_quote!(nonempty::NEString);
        // TODO the :: here is awkward
        Self::new_py(["typing"], "DroppedStdKeywords")
            .rstype(parse_quote!(Vec::<(#keypath, #valpath)>))
            .set_default(PyList::new_dummy())
    }

    fn new_std_keyword() -> Self {
        let path = parse_quote!(fireflow_types::keys::StdKey);
        Self::new_py(["typing"], "StdKey").rstype(path)
    }

    fn new_pseudo_std_keyword() -> Self {
        let path = parse_quote!(fireflow_types::keys::PseudoStdKey);
        Self::new_py(["typing"], "PseudoStdKey").rstype(path)
    }

    fn new_nonstd_keyword() -> Self {
        let path = parse_quote!(fireflow_types::keys::nonstd::NonStdKey);
        Self::new_py(["typing"], "NonStdKey").rstype(path)
    }

    fn new_pseudo_non_std_keyword() -> Self {
        let path = parse_quote!(fireflow_types::keys::PseudoNonStdKey);
        Self::new_py(["typing"], "PseudoNonStdKey").rstype(path)
    }

    fn new_any_keyword() -> Self {
        let path = parse_quote!(fireflow_types::keys::AnyKey);
        Self::new_py(["typing"], "AnyKey").rstype(path)
    }

    fn new_meas_index() -> Self {
        let path = parse_quote!(fireflow_types::index::MeasIndex);
        Self::new_py(["typing"], "MeasIndex").rstype(path)
    }

    fn new_sub_patterns() -> Self {
        let path = parse_quote!(fireflow_types::std_pattern::SubPatterns);
        Self::new_py(["typing"], "SubPatterns")
            .rstype(path)
            .set_default(PyDict::new_dummy())
    }

    fn new_std_key_patterns(dollar: bool) -> Self {
        let path = parse_quote!(fireflow_types::std_pattern::StdKeyPatterns<#dollar>);
        Self::new_py(["typing"], "StdKeyPatterns")
            .rstype(path)
            .set_default(PyList::new_dummy())
    }

    fn new_key_pairs() -> Self {
        let path: Path = parse_quote!(fireflow_types::keystring_pairs::KeyPairs);
        // TODO exception if dict keys are not unique
        Self::new_py(["typing"], "KeyPairs")
            .rstype(path)
            .set_default(PyDict::new_dummy())
    }

    fn new_std_key_values() -> Self {
        let path = config_path("StdKeyValues");
        // TODO exception if dict keys are not unique
        Self::new_py(["typing"], "StdKeyValues")
            .rstype(path)
            .set_default(PyDict::new_dummy())
    }

    fn new_meas_with_name_and_scale(version: Version) -> Self
    where
        E: Clone,
    {
        let name_pytype = PyType::<PyException>::new_versioned_shortname(version);
        let name_rstype = name_pytype.as_rust_type();
        let meas_opt_pyname = pyoptical(version);
        let meas_tmp_pyname = pytemporal(version);
        let scale_pytype = PyType::<PyException>::new_scale(version);
        let scale_rstype = scale_pytype.as_rust_type();
        let meas_argtype = parse_quote!(PyEithers<#name_rstype, #meas_tmp_pyname, #meas_opt_pyname, #scale_rstype>);
        let vsu = version.short_underscore();
        Self::new_py(["typing"], format!("Measurements{vsu}")).rstype(meas_argtype)
    }

    fn new_header_named_offsets() -> Self {
        let nt = quote!(fireflow_core::segment::read::HeaderOffsetsName);
        let path = parse_quote!(fireflow_core::segment::read::NamedOffsets<#nt>);
        Self::new_py(["typing"], "HeaderNamedOffsets").rstype(path)
    }

    fn new_header_or_supp_named_offsets() -> Self {
        let nt = quote!(fireflow_core::segment::read::HeaderOrSuppOffsetsName);
        let path = parse_quote!(fireflow_core::segment::read::NamedOffsets<#nt>);
        Self::new_py(["typing"], "HeaderOrSuppNamedOffsets").rstype(path)
    }

    fn new_text_named_offsets() -> Self {
        let nt = quote!(fireflow_core::segment::read::TextOffsetsName);
        let path = parse_quote!(fireflow_core::segment::read::NamedOffsets<#nt>);
        Self::new_py(["typing"], "TextNamedOffsets").rstype(path)
    }

    fn new_supp_text_named_offsets() -> Self {
        let nt = quote!(fireflow_core::segment::read::SuppTextOffsetsName);
        let path = parse_quote!(fireflow_core::segment::read::NamedOffsets<#nt>);
        Self::new_py(["typing"], "SuppTEXTNamedOffsets").rstype(path)
    }

    fn new_original_offsets() -> Self {
        let path = parse_quote!(fireflow_core::segment::read::OriginalOffsets);
        Self::new_py(["typing"], "OriginalOffsets").rstype(path)
    }

    fn new_offset_pair(n: &str) -> Self {
        let t = format_ident!("{n}");
        let path = parse_quote!(fireflow_core::segment::read::#t);
        Self::new_py(["typing"], "FinalOffsets").rstype(path)
    }

    fn new_text_segment() -> Self {
        Self::new_offset_pair("PrimaryTextOffsets")
    }

    fn new_supp_text_offsets() -> Self {
        Self::new_offset_pair("SupplementalTextOffsets")
    }

    fn new_data_offsets(src: SegmentSrc) -> Self {
        let id = match src {
            SegmentSrc::Header => "HeaderDataOffsets",
            SegmentSrc::Any => "AnyDataOffsets",
        };
        Self::new_offset_pair(id)
    }

    fn new_analysis_offsets(src: SegmentSrc) -> Self {
        let id = match src {
            SegmentSrc::Header => "HeaderAnalysisOffsets",
            SegmentSrc::Any => "AnyAnalysisOffsets",
        };
        Self::new_offset_pair(id)
    }

    fn new_dark_bytes() -> Self {
        let path = parse_quote!(fireflow_core::core::DarkBytes);
        Self::new_py(["typing"], "DarkBytes").rstype(path)
    }

    fn new_scale_fix() -> Self {
        let path = keyword_path("AnyMeasScaleFix");
        Self::new_py(["typing"], "MeasScaleDiagnostic").rstype(path)
    }

    fn new_gate_scale_fix() -> Self {
        let path = keyword_path("ScaleFix");
        Self::new_py(["typing"], "GateScaleDiagnostic").rstype(path)
    }

    fn new_ne_str() -> Self {
        let path: Path = parse_quote!(nonempty::NEString);
        Self::new_py(["typing"], "NEStr").rstype(path)
    }

    fn new_ne_truncated_str() -> Self {
        let path = parse_quote!(fireflow_core::api::TruncatedNEString);
        Self::new_py(["typing"], "NEStr").rstype(path)
    }

    fn new_ne_truncated_bytes() -> Self {
        let path = parse_quote!(fireflow_core::api::TruncatedNEBytes);
        Self::new_py(["typing"], "NEBytes").rstype(path)
    }

    fn new_ne_string_or_bytes() -> Self {
        let path = parse_quote!(fireflow_core::types::string_or_bytes::NEStringOrBytes);
        Self::new_py(["typing"], "NEStrOrBytes").rstype(path)
    }

    fn new_key_or_bytes() -> Self {
        let path = parse_quote!(fireflow_core::api::KeyOrBytes);
        Self::new_py(["typing"], "KeyOrBytes").rstype(path)
    }

    fn new_version() -> Self {
        let path = parse_quote!(fireflow_types::keywords::Version);
        Self::new_py(["typing"], "FCSVersion").rstype(path)
    }

    fn new_analysis() -> Self {
        let path = parse_quote!(fireflow_core::core::Analysis);
        Self::new_py(["typing"], "AnalysisBytes")
            .rstype(path)
            .set_default(PyStr::default())
    }

    fn new_other() -> Self {
        let path = parse_quote!(fireflow_core::core::Other);
        Self::new_py(["typing"], "OtherBytes").rstype(path)
    }
}

impl<E> PyType<E> {
    fn map_exc<F: Clone + Fn(E) -> E1, E1>(self, f: F) -> PyType<E1> {
        match self {
            Self::Bool(x) => x.map_exc(f).into(),
            Self::Bytes(x) => x.map_exc(f).into(),
            Self::Str(x) => x.map_exc(f).into(),
            Self::Int(x) => x.map_exc(f).into(),
            Self::Float(x) => x.map_exc(f).into(),
            Self::Decimal(x) => x.map_exc(f).into(),
            Self::List(x) => x.map_exc(f).into(),
            Self::Dict(x) => x.map_exc(f).into(),
            Self::Date(x) => x.map_exc(f).into(),
            Self::Time(x) => x.map_exc(f).into(),
            Self::Datetime(x) => x.map_exc(f).into(),
            Self::PyClass(x) => x.map_exc(f).into(),
            Self::PyAlias(x) => x.map_exc(f).into(),
            Self::Option(x) => x.map_exc(f).into(),
            Self::Union(x) => x.map_exc(f).into(),
            Self::Tuple(xs) => xs.map_exc(f).into(),
            Self::StrLiteral(x) => x.into(),
            Self::IntLiteral(x) => x.into(),
            Self::Dummy => PyType::Dummy,
        }
    }

    fn doc_text_default(&self) -> String {
        match self {
            Self::Bool(x) => x.doc_text_default(),
            Self::Bytes(x) => x.doc_text_default(),
            Self::Str(x) => x.doc_text_default(),
            Self::Int(x) => x.doc_text_default(),
            Self::Float(x) => x.doc_text_default(),
            Self::Decimal(x) => x.doc_text_default(),
            Self::List(x) => x.doc_text_default(),
            Self::Dict(x) => x.doc_text_default(),
            Self::Option(x) => x.doc_text_default(),
            Self::StrLiteral(x) => x.doc_text_default_with(|s| format!("\"{s}\"")),
            Self::IntLiteral(x) => x.doc_text_default_with(|s| format!("{s}")),
            Self::Union(x) => x.head0.doc_text_default(),
            Self::Tuple(xs) => {
                let ps: Vec<_> = xs.inner.iter().map(Self::doc_text_default).collect();
                format!("({})", ps.into_iter().join(", "))
            }
            Self::PyAlias(x) => x.doc_text_default(),
            Self::Date(_) => panic!("No default for date"),
            Self::Time(_) => panic!("No default for time"),
            Self::Datetime(_) => panic!("No default for datetime"),
            Self::PyClass(_) => panic!("No default for arbitrary class"),
            Self::Dummy => panic!("No default for dummy type"),
        }
    }

    fn doc_rs_default(&self) -> TokenStream2 {
        match self {
            Self::Bool(x) => x.doc_rs_default(),
            Self::Bytes(x) => x.doc_rs_default(),
            Self::Str(x) => x.doc_rs_default(),
            Self::Int(x) => x.doc_rs_default(),
            Self::Float(x) => x.doc_rs_default(),
            Self::Decimal(x) => x.doc_rs_default(),
            Self::List(x) => x.doc_rs_default(),
            Self::Dict(x) => x.doc_rs_default(),
            Self::Option(x) => x.doc_rs_default(),
            Self::PyAlias(x) => x.doc_rs_default(),
            Self::StrLiteral(x) => x.doc_rs_default(),
            Self::IntLiteral(x) => x.doc_rs_default(),
            Self::Union(x) => x.doc_rs_default(),
            Self::Tuple(xs) => {
                let rs: Vec<_> = xs.inner.iter().map(Self::doc_rs_default).collect();
                xs.rstype.as_ref().map_or(quote!((#(#rs),*)), |y| {
                    let z = path_strip_args(y.clone());
                    quote!(#z::default())
                })
            }
            Self::Date(_) => panic!("No default for date"),
            Self::Time(_) => panic!("No default for time"),
            Self::Datetime(_) => panic!("No default for datetime"),
            Self::PyClass(_) => panic!("No default for arbitrary class"),
            Self::Dummy => panic!("No default for dummy type"),
        }
    }

    fn stub_type(&self) -> String
    where
        E: Clone + PartialEq + Eq + Hash,
    {
        self.as_atom().flatten_unions().stub_type()
    }
}

impl<E: From<PyException>> PyType<E> {
    fn new_versioned_shortname(version: Version) -> Self {
        if version < Version::FCS3_1 {
            PyOpt::new1(PyAlias::new_shortname()).into()
        } else {
            let inner = quote!(fireflow_core::types::shortname::Shortname);
            let outer = parse_quote!(fireflow_core::text::optional::Identity<#inner>);
            PyAlias::new_shortname().rstype(outer).into()
        }
    }

    fn new_scale(version: Version) -> Self {
        if version == Version::FCS2_0 {
            PyOpt::new_scale2_0().into()
        } else {
            PyAlias::new_scale3_0().into()
        }
    }
}

impl ArgPyType {
    fn as_exceptions(&self) -> Vec<ArgPyException> {
        let go = |e: &Option<ArgPyException>| e.iter().cloned().collect();
        let walk = |mut acc: Vec<ArgPyException>, pt: &Self| {
            acc.extend(pt.as_exceptions());
            acc
        };
        // TODO clean this up
        match self {
            Self::Bool(x) => go(&x.exc),
            Self::Bytes(x) => go(&x.exc),
            Self::Str(x) => go(&x.exc),
            Self::Int(x) => go(&x.exc),
            Self::Float(x) => go(&x.exc),
            Self::Decimal(x) => go(&x.exc),
            Self::Date(x) => go(&x.exc),
            Self::Time(x) => go(&x.exc),
            Self::Datetime(x) => go(&x.exc),
            Self::PyClass(x) => go(&x.exc),
            Self::PyAlias(x) => go(&x.exc),
            Self::Option(x) => walk(vec![], &x.inner),
            Self::Union(x) => {
                let acc0 = x.exc.iter().cloned().collect();
                let acc1 = walk(walk(acc0, &x.head0), &x.head1);
                x.tail.iter().fold(acc1, walk)
            }
            Self::List(x) => {
                let y = x
                    .inner
                    .clone()
                    .map_exc(|e| e.map_mod(ExcNameMod::add_list))
                    .as_exceptions();
                x.exc.iter().cloned().chain(y).collect()
            }
            Self::Dict(x) => {
                let k = x
                    .key
                    .clone()
                    .map_exc(|e| e.map_mod(ExcNameMod::add_dict_key))
                    .as_exceptions();
                let v = x
                    .value
                    .clone()
                    .map_exc(|e| e.map_mod(ExcNameMod::add_dict_val))
                    .as_exceptions();
                x.exc.iter().cloned().chain(k).chain(v).collect()
            }
            Self::Tuple(xs) => {
                let fmt = |i, x: Self| x.map_exc(|e| e.map_mod(|m| ExcNameMod::add_field(m, i)));
                let mut ys = xs.inner.iter().cloned().enumerate().map(|(i, x)| fmt(i, x));
                let acc0 = xs.exc.clone().into_iter().collect();
                if let Some(y) = ys.next() {
                    let acc = walk(acc0, &y);
                    ys.fold(acc, |a, x| walk(a, &x))
                } else {
                    acc0
                }
            }
            Self::StrLiteral(_) | Self::IntLiteral(_) | Self::Dummy => vec![],
        }
    }
}

// impl RsInt {
//     fn lower(&self) -> &'static str {
//         match self {
//             Self::U8 | Self::U16 | Self::U32 | Self::U64 | Self::Usize => "0",
//             Self::NonZeroU8 | Self::NonZeroUsize => "1",
//             Self::I32 => "-2**31",
//             Self::I128 => "-2**127",
//         }
//     }

//     fn upper(&self) -> String {
//         match self {
//             Self::U8 | Self::NonZeroU8 => "255".into(),
//             Self::U16 => "2**16-1".into(),
//             Self::U32 => "2**32-1".into(),
//             Self::I32 => "2**31-1".into(),
//             Self::I128 => "2**127-1".into(),
//             Self::U64 => "2**64-1".into(),
//             Self::Usize | Self::NonZeroUsize => format!("2**{}-1", usize::BITS),
//         }
//     }

//     fn exc_desc(&self) -> String {
//         format!(
//             "if {ARG_TOKEN} is less than {} or greater than {}",
//             code(self.lower()),
//             code(self.upper())
//         )
//     }
// }

impl DocArgRWIvar {
    fn new_ivar_rw(
        argname: impl fmt::Display,
        pytype: impl Into<ArgPyType>,
        desc: impl fmt::Display,
        fallible: bool,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        g: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        DocArgParam::new_param(argname, pytype, desc).into_rw(fallible, f, g)
    }

    fn new_opt_ivar_rw(
        argname: impl fmt::Display,
        pytype: impl Into<ArgPyType>,
        desc: impl fmt::Display,
        fallible: bool,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        g: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        let pt = PyOpt::new1(pytype.into());
        Self::new_ivar_rw(argname, pt, desc, fallible, f, g).def_auto()
    }

    fn new_kw_ivar(kw: Kw, def: bool) -> Self {
        let path = kw.type_name();

        let get_f = |_: &Ident, pt: &ArgPyType| {
            let optional = matches!(pt, PyType::Option(_));
            let get_inner = format_ident!("{}", if optional { "metaroot_opt" } else { "metaroot" });
            let clone_inner = format_ident!("{}", if optional { "cloned" } else { "clone" });
            quote!(self.0.#get_inner::<#path>().#clone_inner())
        };
        let set_f = |n: &Ident, _: &ArgPyType| quote!(self.0.set_metaroot(#n));

        DocArgParam::new_kw_param(kw, None, def).into_rw(false, get_f, set_f)
    }

    fn new_kw_ivar1(kw: Kw) -> Self {
        Self::new_kw_ivar(kw, true)
    }

    fn new_meas_kw_ivar(kw: MeasKw, desc: Option<&str>) -> Self {
        let pytype = kw.as_pytype();
        let full_path = pytype.as_rust_type();

        let preamble = format!("Value of {}.", kw.kw());
        let d = match desc {
            None => preamble,
            Some(d) => format!("{preamble} {d}"),
        };

        let get_f = |_: &Ident, pt: &ArgPyType| {
            if matches!(pt, PyType::Option(_)) {
                quote! {
                    let x: &#full_path = self.0.as_ref();
                    x.as_ref().cloned()
                }
            } else {
                quote! {
                    let x: &#full_path = self.0.as_ref();
                    x.clone()
                }
            }
        };
        let set_f = |n: &Ident, _: &ArgPyType| quote!(*self.0.as_mut() = #n);

        Self::new_ivar_rw(kw.fun_singular_name(), pytype, d, false, get_f, set_f).def_auto()
    }

    fn new_meas_kw_ivar1(kw: MeasKw) -> Self {
        Self::new_meas_kw_ivar(kw, None)
    }

    fn new_data_schema_ivar(version: Version) -> Self {
        let ascii_schema = ["FixedAsciiDataSchema", "DelimAsciiDataSchema"];
        let non_mixed_schema = [
            "VariableUintDataSchema",
            "SingleUintDataSchema",
            "BigLittleF32DataSchema",
            "BigLittleF64DataSchema",
        ];
        let ordered_schema = [
            "OrderedUintDataSchema",
            "OrderedF32DataSchema",
            "OrderedF64DataSchema",
        ];

        let data_schema_pytype = match version {
            Version::FCS3_2 => {
                let u: PyUnion<_> = ascii_schema
                    .into_iter()
                    .chain(non_mixed_schema)
                    .chain(["MixedDataSchema"])
                    .map(PyClass::new1)
                    .collect();
                u.rstype(parse_quote!(PyDataSchema3_2))
            }
            Version::FCS3_1 => {
                let u: PyUnion<_> = ascii_schema
                    .into_iter()
                    .chain(non_mixed_schema)
                    .map(PyClass::new1)
                    .collect();
                u.rstype(parse_quote!(PyNonMixedDataSchema))
            }
            _ => {
                let u: PyUnion<_> = ascii_schema
                    .into_iter()
                    .chain(ordered_schema)
                    .map(PyClass::new1)
                    .collect();
                u.rstype(parse_quote!(PyOrderedDataSchema))
            }
        };
        let data_schema_desc = if version == Version::FCS3_2 {
            format!(
                "Schema to describe data encoding. Represents {PNB}, {PNR}, {BYTEORD}, \
                 {DATATYPE}, and {PNDATATYPE}"
            )
        } else {
            format!(
                "Schema to describe data encoding. Represents {PNB}, {PNR}, {BYTEORD}, \
                 and {DATATYPE}."
            )
        };

        Self::new_ivar_rw(
            "data_schema",
            data_schema_pytype,
            data_schema_desc,
            true,
            |_, _| quote!(self.0.data_schema().clone().into()),
            |_, _| quote!(Ok(self.0.set_data_schema(data_schema.into())?)),
        )
    }

    fn new_df_ivar() -> Self {
        // use polars df here because we need to manually add names
        DocArg::new_data_param(true).into_rw(
            true,
            |_, pt| {
                let rt = pt.as_rust_type();
                quote! {
                    let ns = self.0.all_shortnames();
                    let data = PyFCSDataFrame(self.0.data().clone());
                    #rt(data.as_polars_dataframe(&ns[..]))
                }
            },
            |n, _| {
                quote! {
                    let d = PyFCSDataFrame::try_from(#n)?;
                    Ok(self.0.set_data(d.0)?)
                }
            },
        )
    }

    fn new_analysis_ivar() -> Self {
        DocArg::new_analysis_param(true).into_rw(
            false,
            |_, _| quote!(self.0.analysis().clone()),
            |n, _| quote!(*self.0.analysis_mut() = #n.into()),
        )
    }

    fn new_others_ivar() -> Self {
        DocArg::new_others_param(true).into_rw(
            false,
            |_, _| quote!(self.0.others().clone()),
            |n, _| quote!(*self.0.others_mut() = #n.into()),
        )
    }

    fn new_timestamps_ivar() -> [Self; 3] {
        let make_time_ivar = |is_start: bool| {
            let (kw, name) = if is_start {
                (BTIM, "btim")
            } else {
                (ETIM, "etim")
            };
            let get_naive = format_ident!("{name}_naive");
            let set_naive = format_ident!("set_{name}_naive");
            let desc = format!("Value of {kw}.");
            Self::new_opt_ivar_rw(
                name,
                PyTime::default(),
                desc,
                false,
                |_, _| quote!(self.0.#get_naive()),
                |n, _| quote!(self.0.#set_naive(#n)),
            )
        };

        let date_arg = Self::new_opt_ivar_rw(
            "date",
            PyDate::default(),
            format!("Value of {DATE}."),
            false,
            |_, _| quote!(self.0.date_naive()),
            |n, _| quote!(self.0.set_date_naive(#n)),
        );

        [make_time_ivar(true), make_time_ivar(false), date_arg]
    }

    fn new_datetime_ivar(is_start: bool) -> Self {
        let (kw, name) = if is_start {
            (BEGINDATETIME, "begindatetime")
        } else {
            (ENDDATETIME, "enddatetime")
        };
        let get = format_ident!("{name}");
        let set = format_ident!("set_{name}");
        Self::new_opt_ivar_rw(
            name,
            PyDatetime::default(),
            format!("Value for {kw}."),
            true,
            |_, _| quote!(self.0.#get()),
            |n, _| quote!(Ok(self.0.#set(#n)?)),
        )
    }

    fn new_comp_ivar(is_2_0: bool) -> Self {
        let rstype: Path = parse_quote!(fireflow_core::types::compensation::Compensation);
        let desc = if is_2_0 {
            format!(
                "The compensation matrix. Must be a square array with number of \
                 rows/columns equal to the number of measurements. Non-zero \
                 entries will produce a {dfc} keyword.",
                dfc = fcs_kw("$DFCmTOn")
            )
        } else {
            format!(
                "The value of {comp}. Must be a square array with number of \
                 rows/columns equal to the number of measurements.",
                comp = fcs_kw("$COMP")
            )
        };
        Self::new_opt_ivar_rw(
            "comp",
            PyAlias::new_py(["typing"], "Compensation").rstype(rstype),
            desc,
            true,
            |_, _| quote!(self.0.compensation().cloned()),
            |n, _| quote!(Ok(self.0.set_compensation(#n)?)),
        )
    }

    fn new_spillover_ivar() -> Self {
        let desc = formatcp!("Each measurement name must correspond to a {PNN}.");
        DocArgParam::new_kw_param(Kw::Spillover, Some(desc), true).into_rw(
            true,
            |_, _| quote!(self.0.spillover().map(|x| x.clone())),
            |n, _| quote!(Ok(self.0.set_spillover(#n)?)),
        )
    }

    fn new_csvflags_ivar() -> Self {
        let path: Path = parse_quote!(fireflow_core::types::csvflags::CSVFlags);
        let pt = PyAlias::new_py(["typing"], "CsvFlags")
            .rstype(path.clone())
            .set_default(PyList::new_dummy());
        Self::new_ivar_rw(
            "csvflags",
            pt,
            format!(
                "Subset flags (combined values of {csvnflag} and {csmode}).",
                csvnflag = fcs_kw("$CSVnFLAG"),
                csmode = fcs_kw("$CSMODE"),
            ),
            false,
            |_, _| quote!(self.0.metaroot::<#path>().clone()),
            |n, _| quote!(self.0.set_metaroot(#n)),
        )
        .def_auto()
    }

    // TODO exception for mismatch PnN
    fn new_trigger_ivar() -> Self {
        let desc = formatcp!("The measurement name which must match a {PNN}.");
        DocArg::new_kw_param(Kw::Tr, Some(desc), true).into_rw(
            true,
            |_, _| quote!(self.0.metaroot_opt().cloned()),
            |n, _| quote!(Ok(self.0.set_trigger(#n)?)),
        )
    }

    fn new_unstainedcenters_ivar() -> Self {
        let path = keyword_path("UnstainedCenters");
        let d = format!("Each key must match a {PNN}.");
        // TODO exceptions for links
        let desc = Some(d.as_str());
        DocArg::new_kw_param(Kw::UnstainedCenters, desc, true).into_rw(
            true,
            |_, _| quote!(self.0.metaroot::<#path>().clone()),
            |n, _| quote!(Ok(self.0.set_unstained_centers(#n)?)),
        )
    }

    fn new_applied_gates_ivar(version: Version) -> Self {
        // TODO there are version-specific exceptions for link failures
        let collapsed_version = if version == Version::FCS3_1 {
            Version::FCS3_0
        } else {
            version
        };
        let vsu = collapsed_version.short_underscore();
        let rstype_inner = format_ident!("AppliedGates{vsu}");
        let full_rstype: Path = parse_quote!(fireflow_core::text::gating::#rstype_inner);
        let rstype = format_ident!("Py{rstype_inner}");
        let gm_pytype = (collapsed_version < Version::FCS3_2).then(|| PyList::new_dummy().into());
        let reg_pytype = PyDict::new_dummy().into();
        let gtype = PyType::from(PyOpt::new_dummy());
        let inner = gm_pytype
            .into_iter()
            .chain([reg_pytype, gtype])
            .collect::<PyTuple<_>>();

        let pytype = PyAlias::new_py(["typing"], format!("AppliedGates{vsu}"))
            .rstype(parse_quote!(#rstype))
            .set_default(inner);

        let desc = if collapsed_version < Version::FCS3_2 {
            format!("Value for {GM_ANY}/{RN_ANY}/{GATING}/{GATE} keywords.")
        } else {
            format!("Value for {RN_ANY}/{GATING} keywords.")
        };

        let param = DocArgParam::new_param("applied_gates", pytype, desc).def_auto();

        if collapsed_version == Version::FCS2_0 {
            param.into_rw(
                false,
                |_, _| quote!(self.0.metaroot::<#full_rstype>().clone().into()),
                |n, _| quote!(self.0.set_metaroot::<#full_rstype>(#n.into())),
            )
        } else {
            let setter = format_ident!("set_applied_gates_{vsu}");
            param.into_rw(
                true,
                |_, _| quote!(self.0.metaroot::<#full_rstype>().clone().into()),
                |n, _| quote!(Ok(self.0.#setter(#n.into())?)),
            )
        }
    }

    // fn new_scale_ivar(version: Version) -> Self {
    //     Self::new_opt_ivar_rw(
    //         "scale",
    //         PyUnion::new_scale(version),
    //         format!(
    //             "Value for {PNE}. Empty tuple means linear scale; 2-tuple encodes \
    //              decades and offset for log scale"
    //         ),
    //         false,
    //         |_, _| quote!(*self.0.as_ref()),
    //         |n, _| quote!(*self.0.scale_mut() = #n.into()),
    //     )
    // }

    // fn new_transform_ivar() -> Self {
    //     let d = format!(
    //         "Value for {PNE} and/or {PNG}. Singleton float encodes gain ({PNG}) \
    //          and implies linear scaling (ie {PNE} is {linear}). 2-tuple encodes \
    //          decades and offset for log scale, and implies {PNG} is not set.",
    //         linear = code("0,0"),
    //     );
    //     Self::new_ivar_rw(
    //         "transform",
    //         PyUnion::new_scale3_0(),
    //         d,
    //         false,
    //         |_, _| quote!(*self.0.as_ref()),
    //         |n, _| quote!(*self.0.scale_mut() = #n),
    //     )
    // }

    fn new_core_pseudo_nonstandard_keywords_ivar() -> Self {
        let d = format!("Standard keywords which do not start with {DOLLAR_STR}.");
        Self::new_pseudo_nonstandard_keywords_ivar(
            d.as_str(),
            |_, _| quote!(self.0.pseudo_nonstandard_keywords().clone()),
            |n, _| quote!(self.0.set_pseudo_nonstandard_keywords(#n)),
        )
    }

    fn new_core_nonstandard_keywords_ivar() -> Self {
        let d = format!("Non-standard keywords. Keys must not start with {DOLLAR_STR}.");
        Self::new_nonstandard_keywords_ivar(
            d.as_str(),
            |_, _| quote!(self.0.nonstandard_keywords().clone()),
            |n, _| quote!(self.0.set_nonstandard_keywords(#n)),
        )
    }

    fn new_pseudo_nonstandard_keywords_ivar(
        desc: &str,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        g: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        let p = PyAlias::new_pnonstd_keywords();
        Self::new_ivar_rw("pseudo_nonstandard_keywords", p, desc, false, f, g).def_auto()
    }

    fn new_nonstandard_keywords_ivar(
        desc: &str,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        g: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        let p = PyAlias::new_nonstd_keywords();
        Self::new_ivar_rw("nonstandard_keywords", p, desc, false, f, g).def_auto()
    }

    fn attribute_stub(&self) -> String {
        format!("{}: {}", self.argname, self.pytype.stub_type())
    }
}

impl DocArgROIvar {
    fn new_ivar_ro(
        argname: impl fmt::Display + Clone,
        pytype: impl Into<ArgPyType>,
        desc: impl fmt::Display,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> Self {
        DocArgParam::new_param(argname, pytype, desc).into_ro(f)
    }

    fn new_version_ivar() -> Self {
        let p = PyAlias::new_version();
        let d = "The FCS version.";
        Self::new_ivar_ro("version", p, d, |_, _| quote!(self.0.version))
    }

    fn new_endian_param() -> Self {
        let n = 4_usize;
        let xs = (1..=n).join(",");
        let ys = (1..=n).rev().join(",");
        let body = quote!(self.0.byte_order());
        let d = format!(
            "If {BYTEORD_BIG_STR} use big endian ({bigval}) for encoding values; \
             if {BYTEORD_LITTLE_STR} use little endian ({littleval}).",
            bigval = code(ys),
            littleval = code(xs),
        );
        Self::new_ivar_ro("endian", PyAlias::new_endian(), d, |_, _| body)
            .def_str(tk::BYTEORD_LITTLE.as_str())
    }

    fn new_version_scores_param() -> Self {
        let desc = "Scores generated if version was guessed.";
        let t = PyAlias::new_py(["typing"], "KeywordVersionScores");
        let p = PyOpt::new1(t).rstype(parse_quote!(
            Option<(
                PyKeywordVersionScore,
                PyKeywordVersionScore,
                PyKeywordVersionScore,
                PyKeywordVersionScore,
            )>
        ));
        DocArgParam::new_param("version_scores", p, desc).into_ro(|_, _| {
            quote!(self.0.version_scores.clone().map(|(a, b, c, d)| (
                a.into(),
                b.into(),
                c.into(),
                d.into()
            )))
        })
    }

    fn new_dataset_ivar(is_std: bool) -> Self {
        let (class_name, dataset_type) = if is_std {
            ("StdDatasetFromKwsOutput", "std")
        } else {
            ("FlatDatasetFromKwsOutput", "flat")
        };
        Self::new_ivar_ro(
            "dataset",
            PyClass::new_py(["api"], class_name),
            format!("Output when making {dataset_type} {TEXT} and {DATA}."),
            |n, _| quote!(self.0.#n.clone().into()),
        )
    }

    fn new_uint_ranges_ivar() -> Self {
        Self::new_ivar_ro(
            UINT_RANGES,
            PyList::new1(PyAlias::new_full_int_range()),
            format!(
                "The maximum value of each measurement. Corresponds to the {PNR} \
                 keyword less one."
            ),
            |_, _| quote!(fireflow_core::data::LayoutRanges::ranges(&self.0)),
        )
    }

    fn new_byte_width_ivar() -> Self {
        Self::new_ivar_ro(
            "byte_width",
            PyAlias::new_arg_bytes(),
            format!(
                "The width of the data schema in bytes. Must be an integer 1 to 8. \
                 All in {arg} must be able to fit within the allotted bytes.",
                arg = arg(UINT_RANGES),
            ),
            |_, _| quote!(self.0.byte_width()),
        )
        .def_int(4)
    }

    fn new_unigate_ivar() -> Self {
        Self::new_ivar_ro(
            "gate",
            PyType::from(PyTuple::new_unigate()),
            "The lower and upper bounds of the gate.",
            |n, _| quote!(self.0.#n.clone()),
        )
    }

    fn new_bigate_ivar() -> Self {
        Self::new_ivar_ro(
            "vertices",
            PyList::new_vertices(),
            "The vertices of a polygon gate. Must not be empty.",
            |n, _| quote!(self.0.#n.clone()),
        )
    }

    fn new_is_gate_ivar(name: impl fmt::Display + Clone, refer: impl fmt::Display) -> Self {
        Self::new_ivar_ro(
            name,
            PyBool::default(),
            format!(
                "If {TRUE}, {arg} refers to a {GM_ANY} keyword, otherwise {PN_ANY}.",
                arg = arg(refer),
            ),
            |n, _| quote!(self.0.#n()),
        )
        .def_auto()
    }

    fn property_stub(&self) -> Vec<String> {
        property_stub_str(&self.pytype, &self.argname)
    }
}

impl DocArgParam {
    fn new_param(
        argname: impl fmt::Display,
        pytype: impl Into<ArgPyType>,
        desc: impl fmt::Display,
    ) -> Self {
        let pt = pytype.into();
        Self::new(argname.to_string(), pt, desc.to_string(), None, NoMethods)
    }

    fn new_kw_param(kw: Kw, desc: Option<&str>, def: bool) -> Self {
        let preamble = format!("Value of {}.", kw.kw());
        let d = match desc {
            None => preamble,
            Some(d) => format!("{preamble} {d}"),
        };
        Self::new_param(kw.fun_name(), kw.as_pytype(), d).def_auto_if(def)
    }

    fn new_bool_param(name: impl fmt::Display, desc: impl fmt::Display) -> Self {
        Self::new_param(name, PyBool::default(), desc).def_auto()
    }

    fn new_tri_flag_param(
        name: impl fmt::Display,
        false_is_error: bool,
        ident_name: &str,
        desc: impl fmt::Display,
        exc: PyreflowError,
    ) -> Self {
        let e = format!("raise {}", exc.fmt_ref());
        let w = "throw warning".into();
        let (false_action, true_action) = if false_is_error { (e, w) } else { (w, e) };
        let d = format!(
            "{desc} If {false_}, {false_action}. If {true_}, {true_action}. \
             If {silent}, do nothing.",
            false_ = code_str(tc::TRI_FALSE_LEVEL),
            true_ = code_str(tc::TRI_TRUE_LEVEL),
            silent = code_str(tc::TRI_SILENT_LEVEL),
        );
        let pt = PyAlias::new_tri_flag(ident_name);
        let def = DocDefault::Str(tc::TriFlag::first_str().to_owned());
        Self::new_param(name, pt, d).def(def)
    }

    fn new_proc_kw_fail(
        name: impl fmt::Display,
        ident_name: &str,
        desc: impl fmt::Display,
    ) -> Self {
        let path = types_config_path(ident_name);
        let pt = PyAlias::new_py(["typing"], "ProcessKeywordFailure").rstype(path);
        Self::new_param(name, pt, desc).def_str(tc::ProcessKeywordFailure::first_str())
    }

    fn new_opt_param(
        name: impl fmt::Display,
        pytype: impl Into<ArgPyType>,
        desc: impl fmt::Display,
    ) -> Self {
        Self::new_param(name, PyOpt::new1(pytype), desc).def_auto()
    }

    fn into_ro(self, f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2) -> DocArgROIvar {
        let methods = GetMethod::from_pytype(self.argname.as_str(), &self.pytype, f);
        DocArgROIvar::new(self.argname, self.pytype, self.desc, self.default, methods)
    }

    fn into_rw(
        self,
        fallible: bool,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        g: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> DocArgRWIvar {
        let methods =
            GetSetMethods::from_pytype(self.argname.as_str(), &self.pytype, fallible, f, g);
        DocArgRWIvar::new(self.argname, self.pytype, self.desc, self.default, methods)
    }

    fn new_dataset_offset_param(default: bool) -> Self {
        let desc = "Starting position in the file of the dataset to be read.";
        Self::new_param("dataset_offset", PyInt::new_dataset_offset(), desc).def_auto_if(default)
    }

    // fn new_dataset_len_param() -> Self {
    //     let desc = format!(
    //         "The length of the dataset to be read; should correspond to \
    //          {NEXTDATA} or end of file (whichever is lesser) minus the starting \
    //          offset of the dataset."
    //     );
    //     Self::new_param("dataset_len", PyOpt::new1(PyInt::new_nbytes()), desc).def_auto()
    // }

    fn new_skip_param(desc: impl fmt::Display) -> Self {
        let pt = PyOpt::new1(PyInt::new_int(RsInt::Usize));
        Self::new_param(ta::SKIP, pt, desc).def_auto()
    }

    fn new_limit_param(desc: &str) -> Self {
        let pt = PyOpt::new1(PyInt::new_int(RsInt::Usize));
        Self::new_param(ta::LIMIT, pt, desc).def_auto()
    }

    fn new_scan_param() -> Self {
        let desc = format!(
            "If {TRUE}, scan through file to find next dataset based on version \
             tags rather than relying on {NEXTDATA}."
        );
        Self::new_param(ta::SCAN, PyBool::default(), desc).def_auto()
    }

    fn new_mmap_param() -> Self {
        let desc = format!(
            "If {TRUE}, memory-map the file while reading. This is likely to be \
             faster. The user must ensure that the file is not modified while \
             reading, otherwise the mapping will be invalid and terrible things \
             will happen."
        );
        Self::new_param(ta::MMAP, PyBool::default(), desc).def_auto()
    }

    fn new_path_param(read: bool) -> Self {
        let s = if read { "read" } else { "written" };
        let pt = PyClass::new1("Path")
            .docpath(["~pathlib"])
            .rstype(parse_quote!(std::path::PathBuf));
        Self::new_param("path", pt, format!("Path to be {s}."))
    }

    fn new_header_param() -> Self {
        let d = format!("The {HEADER} from parsed file");
        Self::new_param("header", PyClass::new_py(["api"], "Header"), d)
    }

    fn new_header_and_supp_param() -> Self {
        let d = format!("The {HEADER} and supplemental {TEXT} offsets from parsed file");
        let p = PyClass::new_py(["api"], "HeaderAndSuppOffsets");
        Self::new_param("header", p, d)
    }

    fn new_std_keywords_param() -> Self {
        Self::new_param("std", PyAlias::new_std_keywords(), "Standard keywords.")
    }

    fn new_pstd_keywords_param(name: &'static str) -> Self {
        Self::new_param(
            name,
            PyAlias::new_pstd_keywords(),
            "Pseudostandard keywords.",
        )
    }

    fn new_pnonstd_keywords_param(name: &'static str) -> Self {
        Self::new_param(
            name,
            PyAlias::new_pnonstd_keywords(),
            "Pseudo-nonstandard keywords.",
        )
    }

    fn new_nonstd_keywords_param() -> Self {
        let desc = "Non-standard keywords.";
        Self::new_param("nonstd", PyAlias::new_nonstd_keywords(), desc)
    }

    fn new_valid_keywords_param(name: &str) -> Self {
        let desc = "Standard and non-standard keywords.";
        Self::new_param(name, PyClass::new_py(["api"], "ValidKeywords"), desc)
    }

    fn new_std_diagnostics_param() -> Self {
        let desc = format!("Diagnostic output from {TEXT} standardization");
        let p = PyClass::new_py(["api"], "StdTEXTDiagnostics");
        Self::new_param("std_diagnostics", p, desc)
    }

    fn new_dataset_offsets_param() -> Self {
        let desc = format!("Offsets used to parse {DATA} and {ANALYSIS}.");
        let p = PyClass::new_py(["api"], "DatasetOffsets");
        Self::new_param("dataset_offsets", p, desc)
    }

    fn new_flat_diagnostics_param() -> Self {
        let desc = format!("Diagnostic data obtained when parsing {TEXT}.");
        let p = PyClass::new_py(["api"], "FlatTEXTDiagnostics");
        Self::new_param("flat_diagnostics", p, desc)
    }

    fn new_repair_diagnostics_param() -> Self {
        let d = "Diagnostic output from repairing keyword list";
        let p = PyClass::new_py(["api"], "RepairDiagnostics");
        Self::new_param("repair_diagnostics", p, d)
    }

    fn new_data_schema_diagnostics_param() -> Self {
        let d = "Diagnostic output from parsing the data schema";
        let p = PyClass::new_py(["api"], "DataSchemaDiagnostics");
        Self::new_param("schema_diagnostics", p, d)
    }

    fn new_dataset_diagnostics_param() -> Self {
        let d = format!("Diagnostic output from parsing {DATA} segment.");
        let p = PyClass::new_py(["api"], "DatasetDiagnostics");
        Self::new_param("dataset_diagnostics", p, d)
    }

    fn new_intra_segment_dark_bytes_param() -> Self {
        let d = "Unparsed bytes between segments.";
        let inner = PyClass::new_py(["api"], "IntraSegmentDarkBytes");
        let p = PyList::new1(inner);
        Self::new_param("intra_segment_dark_bytes", p, d)
    }

    fn new_file_crc_param() -> Self {
        let d = format!(
            "The value of the cyclic redundancy check (CRC) value. \
             FCS 2.0 will always return {NONE}."
        );
        let path = parse_quote!(Option<fireflow_core::core::CRCOutput>);
        let pt = PyAlias::new_py(["typing"], "CRCOutput").rstype(path);
        Self::new_param("file_crc", pt, d)
    }

    fn new_computed_crc_param() -> Self {
        let d = format!(
            "The value of the cyclic redundancy check (CRC) value as computed \
             based on file contents. Will be {NONE} for 2.0 or if the the user \
             chose not to compute the CRC."
        );
        Self::new_param("computed_crc", PyOpt::new1(RsInt::U16), d)
    }

    fn new_uncorrected_header_offsets_param(argname: &str, seg: AnySegment) -> Self {
        let pt = PyAlias::new_original_offsets();
        let desc = format!("The uncorrected {} offsets from {HEADER}.", seg.name());
        Self::new_param(argname, pt, desc)
    }

    fn new_text_offsets_param() -> Self {
        let desc = format!("The primary {TEXT} offsets from {HEADER}.");
        Self::new_param("text", PyAlias::new_text_segment(), desc)
    }

    fn new_data_offsets_param(name: &str, src: SegmentSrc) -> Self {
        let desc = format!("The {DATA} offsets from {src}.");
        Self::new_param(name, PyAlias::new_data_offsets(src), desc)
    }

    fn new_analysis_offsets_param(name: &str, src: SegmentSrc, default: bool) -> Self {
        let desc = format!("The {ANALYSIS} offsets from {src}.");
        let p = PyAlias::new_analysis_offsets(src);
        Self::new_param(name, p, desc).def_auto_if(default)
    }

    fn new_other_offset_pairs_param() -> Self {
        let rstype = parse_quote!(fireflow_core::header::final_offsets::PyFinalOtherOffsets);
        let inner = PyAlias::new_py(["typing"], "FinalOtherOffsets");
        let pt = PyOpt::new1(inner).rstype(rstype);
        let d = format!("The {OTHER} offsets from {HEADER}.");
        Self::new_param("others", pt, d)
    }

    fn new_textdelim_param() -> Self {
        let path = parse_quote!(fireflow_types::textdelim::TEXTDelim);
        let d = format!("if {ARG_TOKEN} is not between 1 and 126");
        let exc = PyException::new_config().desc(d);
        let pytype = PyInt::from(RsInt::U8).rstype(path).exc(exc);
        let desc = format!("Delimiter to use when writing {TEXT}.");
        Self::new_param(ta::DELIM, pytype, desc).def(DocDefault::Int(30))
    }

    fn new_big_other_param() -> Self {
        let desc = format!("If {TRUE} use 20 chars for {OTHER} segment offsets, and 8 otherwise.");
        Self::new_bool_param(ta::BIG_OTHER, desc)
    }

    fn new_compute_write_crc_param() -> Self {
        let desc = format!("If {TRUE} compute the CRC when writing.");
        Self::new_bool_param(ta::W_COMPUTE_CRC, desc)
    }

    fn new_override_fil_param() -> Self {
        let desc = format!(
            "If {TRUE}, replace {} with the name of the output path.",
            Kw::Fil.kw()
        );
        Self::new_bool_param(ta::OVERRIDE_FIL, desc)
    }

    fn new_allow_non_std_time_name_param() -> Self {
        let desc = format!(
            "If {TRUE}, allow the time measurement to be named something other than {}.",
            tc::TIME_MEAS_NAME_STD,
        );
        Self::new_bool_param(ta::ALLOW_NON_STD_TIME_NAME, desc)
    }

    fn new_appendable_param() -> Self {
        const APPENDABLE: &str = "appendable";
        let d = format!(
            "If {TRUE}, set {NEXTDATA} in written dataset so it points to the \
             next dataset. This assumes the next dataset is written, which will \
             require another call to this method with {arg} set to {TRUE}.",
            arg = arg(APPENDABLE),
        );
        Self::new_bool_param(ta::APPENDABLE, d)
    }

    fn new_append_param() -> Self {
        let d = format!(
            "If {TRUE}, append this dataset to the end of the file if it exists \
             and already has at least one dataset in it. This assumes that the \
             previous dataset was written with {arg} set to {TRUE} so \
             that {NEXTDATA} is properly set.",
            arg = arg(ta::APPEND)
        );
        Self::new_bool_param(ta::APPEND, d)
    }

    fn new_paired_measurements_param(version: Version) -> Self {
        let meas_desc = "Measurements corresponding to columns in FCS file. \
                         Temporal must be given zero or one times.";
        let pytype = PyAlias::new_meas_with_name_and_scale(version);
        Self::new_param(MEASUREMENTS, pytype, meas_desc)
    }

    fn new_measurements_param(version: Version) -> Self {
        let meas_desc = "Measurements corresponding to columns in FCS file. \
                         Temporal must be given zero or one times.";
        let pt = PyList::new1(PyUnion::new_measurement(version));
        Self::new_param(MEASUREMENTS, pt, meas_desc)
    }

    fn new_set_meas_param(version: Version) -> Self {
        let d = "The new measurements. The first member of the tuple corresponds to \
                 the measurement name and the second is the measurement object.";
        let pytype = PyAlias::new_meas_with_name_and_scale(version);
        Self::new_param(MEASUREMENTS, pytype, d)
    }

    fn new_allow_shared_names_param() -> Self {
        let exc = PyreflowError::Relational.fmt_ref();
        let d = format!(
            "If {FALSE}, raise {exc} if any non-measurement keywords reference \
             any {PNN} keywords. If {TRUE} raise {exc} if any non-measurement \
             keywords reference a {PNN} which is not present in {measurements}. \
             In other words, {FALSE} forbids named references to exist, and \
             {TRUE} allows named references to be updated. References cannot \
             be broken in either case.",
            measurements = arg(MEASUREMENTS)
        );
        Self::new_bool_param("allow_shared_names", d)
    }

    // TODO this can be specific to each version, for instance, we can call out
    // the exact keywords in each that may have references.
    fn new_skip_index_check_param() -> Self {
        let exc = PyreflowError::Relational.fmt_ref();
        let desc = format!(
            "If {FALSE}, raise {exc} if any non-measurement keyword \
             have an index reference to the current measurements. If \
             {TRUE} allow such references to exist as long as they do \
             not break (which really means that the length of \
             {measurements} is such that existing indices are satisfied).",
            measurements = arg(MEASUREMENTS)
        );
        Self::new_bool_param("skip_index_check", desc)
    }

    fn new_index_param(desc: &str) -> Self {
        Self::new_param("index", PyAlias::new_meas_index(), desc)
    }

    fn new_col_param() -> Self {
        let d = "Data for measurement. Must be same length as existing columns.";
        Self::new_param("col", PyClass::new_series(), d)
    }

    fn new_name_param(short_desc: &str, optional: bool) -> Self {
        let pt = if optional {
            PyOpt::new1(PyAlias::new_shortname()).into()
        } else {
            PyType::from(PyAlias::new_shortname())
        };
        let desc = format!("{short_desc} Corresponds to {PNN}.");
        Self::new_param("name", pt, desc)
    }

    fn new_any_range_param(version: Version) -> Self {
        let desc = format!("Range of measurement. Corresponds to {PNR}.");
        Self::new_param("range", PyAlias::new_any_range(version), desc)
    }

    fn new_scale_param(version: Version) -> Self {
        let pt = PyType::new_scale(version);
        let desc = "The scale to insert. Must be compatible with the \
                    datatype of the column to be inserted.";
        let ret = Self::new_param("scale", pt, desc);
        if version == Version::FCS2_0 {
            ret.def_auto()
        } else {
            ret.def(DocDefault::Float(1.0))
        }
    }

    fn new_allow_loss_param(desc: impl fmt::Display) -> Self {
        let e = PyreflowError::Conversion;
        Self::new_tri_flag_param("allow_loss", true, "AllowLoss", desc, e)
    }

    fn new_data_param(polars_type: bool) -> Self {
        let desc = format!(
            "A dataframe encoding the contents of {DATA}. Number of \
             columns must match number of measurements. May be empty. \
             Types do not necessarily need to correspond to those in the \
             data schema but mismatches may result in truncation."
        );
        let d = format!(
            "If {ARG_TOKEN} contains columns which are not \
             unsigned 8/16/32/64-bit integers or 32/64-bit floats"
        );
        let exc = PyException::new_pyreflow(PyreflowError::EventData).desc(d);
        let pt = PyClass::new_dataframe(polars_type).exc(exc);
        Self::new_param("data", pt, desc)
    }

    fn new_analysis_param(default: bool) -> Self {
        let desc = format!("Contents of the {ANALYSIS} segment.");
        Self::new_param("analysis", PyAlias::new_analysis(), desc).def_auto_if(default)
    }

    fn new_others_param(default: bool) -> Self {
        let desc = format!("A list of (byte) strings encoding the {OTHER} segments.");
        Self::new_param("others", PyList::new_others(), desc).def_auto_if(default)
    }

    fn new_read_header_config_params() -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let conf = types_config_path("ReadHeaderInnerConfig");
        let ps = vec![
            Self::new_text_correction_param(),
            Self::new_data_correction_param(),
            Self::new_analysis_correction_param(),
            Self::new_other_corrections_param(),
            Self::new_max_other_param(),
            Self::new_other_width_param(),
            Self::new_guess_other_width_param(),
            Self::new_squish_offsets_param(),
        ];
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_HEADER_INNER_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_read_offset_config_params(
        version: Option<Version>,
    ) -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let conf = types_config_path("ReadOffsetConfig");
        // If version is provided, it means we are constructing this for a
        // function that assumes HEADER and flat keywords have already been
        // read, in which case the only offsets that potentially need to be
        // adjust are ANALYSIS and DATA from TEXT. FCS2.0 does not have these,
        // which means none of these configuration flags apply if the version is
        // given and it is 2.0.
        let ps = if version == Some(Version::FCS2_0) {
            vec![]
        } else {
            vec![
                Self::new_allow_pseudoempty_param(),
                Self::new_dataset_overflow_limit_param(),
                Self::new_overlap_correction_limit_param(),
            ]
        };
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_OFFSET_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_read_flat_config_params() -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let conf = types_config_path("ReadFlatTEXTInnerConfig");
        let ps = vec![
            Self::new_version_override(),
            Self::new_supp_text_correction(),
            Self::new_nextdata_correction(),
            Self::new_allow_duplicate_supp_text(),
            Self::new_process_supp_text(),
            Self::new_delim_escape_mode(),
            Self::new_allow_non_ascii_delim(),
            Self::new_allow_nonunique(),
            Self::new_allow_even_delims(),
            Self::new_allow_odd_tokens(),
            Self::new_allow_empty_keys(),
            Self::new_allow_delim_at_boundary(),
            Self::new_use_encoding(),
            Self::new_allow_non_ascii_keys(),
            Self::new_allow_non_utf8_values(),
            Self::new_allow_missing_supp_text(),
            Self::new_allow_supp_text_own_delim(),
            Self::new_allow_missing_nextdata(),
            Self::new_trim_value_whitespace(),
        ];
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_FLAT_TEXT_INNER_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_read_std_config_params(
        version: Option<Version>,
        evaled: bool,
    ) -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let parse_indexed_spillover = Self::new_spillover_meas_mode_param();
        let disallow_localtime = Self::new_disallow_localtime_param();
        let add_missing_timestep = Self::new_add_missing_timestep_param();

        let std_common_args = [
            Self::new_dedup_meas_names_param(),
            Self::new_trim_intra_value_whitespace_param(),
            Self::new_time_meas_pattern_param(evaled),
            Self::new_allow_missing_time_param(),
            Self::new_force_linear_scale_param(),
            Self::new_ignore_time_optical_keys_param(),
            Self::new_process_time_optical_keys_param(),
            Self::new_date_pattern_param(evaled),
            Self::new_time_pattern_param(version, evaled),
            Self::new_datetime_pattern_param(evaled),
            Self::new_last_modified_pattern_param(evaled),
            Self::new_allow_other_feature_param(),
            Self::new_process_pseudostandard_param(),
            Self::new_process_hyper_par_param(),
            Self::new_process_other_version_param(),
            Self::new_process_extra_timestep_param(),
            Self::new_fix_log_scale_offsets_param(),
        ]
        .into_iter();

        let ps: Vec<_> = match version {
            Some(Version::FCS2_0) => std_common_args.collect(),
            Some(Version::FCS3_0) => std_common_args.chain([add_missing_timestep]).collect(),
            Some(Version::FCS3_1) => std_common_args
                .chain([add_missing_timestep, parse_indexed_spillover])
                .collect(),
            _ => std_common_args
                .chain([
                    add_missing_timestep,
                    parse_indexed_spillover,
                    disallow_localtime,
                ])
                .collect(),
        };

        let conf = if evaled {
            config_path("EvaledReadStdKeywordsConfig")
        } else {
            config_path("ReadStdKeywordsConfig")
        };
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_STD_KEYWORDS_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_read_repair_config_params() -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let conf = config_path("ReadRepairKeywordsConfig");
        let ps = vec![
            Self::new_ignore_standard_keys(),
            Self::new_promote_to_standard(),
            Self::new_demote_from_standard(),
            Self::new_rename_standard_keys(),
            Self::new_replace_standard_key_values(),
            Self::new_append_standard_keywords(),
            Self::new_substitute_standard_key_values(),
            Self::new_promote_all_to_std_param(),
            Self::new_allow_repair_non_unique_param(),
        ];
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_REPAIR_KEYWORDS_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_read_data_schema_config_params(
        version: Option<Version>,
    ) -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let offset_ps: Vec<_> = match version {
            // none of these apply to 2.0 since there are no offsets in TEXT
            Some(Version::FCS2_0) => vec![],
            _ => vec![
                Self::new_text_data_correction_param(),
                Self::new_text_analysis_correction_param(),
                Self::new_ignore_text_data_offsets_param(),
                Self::new_ignore_text_analysis_offsets_param(),
                Self::new_allow_header_text_offset_mismatch_param(),
                Self::new_allow_missing_required_offsets_param(version),
            ],
        };

        let process_optional_failure = Self::new_process_optional_failure();
        let integer_widths_from_byteord = Self::new_int_width_override_param();
        let integer_byteord_override = Self::new_byteord_override_param();
        let disallow_range_truncation = Self::new_disallow_range_truncation_param();

        let data_schema_ps: Vec<_> = match version {
            Some(Version::FCS3_1 | Version::FCS3_2) => {
                [process_optional_failure, disallow_range_truncation]
                    .into_iter()
                    .collect()
            }
            _ => [
                process_optional_failure,
                integer_widths_from_byteord,
                integer_byteord_override,
                disallow_range_truncation,
            ]
            .into_iter()
            .collect(),
        };

        let conf = types_config_path("ReadDataKeywordsConfig");
        let ps: Vec<_> = offset_ps.into_iter().chain(data_schema_ps).collect();
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_DATA_KEYWORDS_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_read_dataset_config_params(
        version: Option<Version>,
    ) -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let conf = types_config_path("ReadDatasetConfig");
        let args0 = [
            Self::new_data_remainder_limit_param(),
            Self::new_allow_uneven_event_width_param(),
            Self::new_allow_tot_mismatch_param(),
            Self::new_over_bitmask_action(),
            Self::new_over_range_action(),
        ];
        let args1 = if version == Some(Version::FCS2_0) {
            None
        } else {
            Some([
                Self::new_allow_missing_crc_param(),
                Self::new_allow_mismatch_crc_param(),
                Self::new_compute_crc_param(),
            ])
        };
        let args2 = [
            Self::new_read_intra_segment_dark_bytes_param(),
            Self::new_read_post_dataset_dark_bytes_param(),
            Self::new_row_buffer_size_param(true),
        ];
        let ps: Vec<_> = args0
            .into_iter()
            .chain(args1.into_iter().flatten())
            .chain(args2)
            .collect();
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_DATASET_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_shared_config_params() -> (Path, Vec<Self>, Vec<TokenStream2>, TokenStream2) {
        let conf = types_config_path("ReadSharedConfig");
        let warnings_are_errors = Self::new_warnings_are_errors_param();
        let hide_warnings = Self::new_hide_warnings_param();
        let ps = vec![warnings_are_errors, hide_warnings];
        let js = ps.iter().map(IsDocArg::record_into).collect();
        let fields = decl_pydantic_fields("READ_SHARED_CONFIG", &ps[..]);
        (conf, ps, js, fields)
    }

    fn new_write_text_config_params() -> (Path, Vec<Self>, Vec<TokenStream2>) {
        let delim = Self::new_textdelim_param();
        let big_other = Self::new_big_other_param();
        let compute_crc = Self::new_compute_write_crc_param();
        let override_fil = Self::new_override_fil_param();
        let allow_non_std_time_name = Self::new_allow_non_std_time_name_param();
        let conf = types_config_path("WriteTEXTInnerConfig");
        let ps = vec![
            delim,
            big_other,
            compute_crc,
            override_fil,
            allow_non_std_time_name,
        ];
        let js = ps.iter().map(IsDocArg::record_into).collect();
        (conf, ps, js)
    }

    fn new_dedup_meas_names_param() -> Self {
        let d = format!(
            "If {TRUE}, force all {PNN} to be unique by appending \
             {suffix} to each duplicate and incrementing {x} starting at 0.",
            suffix = code_str(format!("{}X", tc::DEDUP_PNN_SEP)),
            x = code("X"),
        );
        Self::new_bool_param(ta::DEDUP_MEAS_NAMES, d)
    }

    fn new_trim_intra_value_whitespace_param() -> Self {
        let d = format!(
            "If {TRUE}, trim whitespace between delimiters such as {comma} \
             and {semicolon} within keyword value strings.",
            comma = code_str(","),
            semicolon = code_str(";"),
        );
        Self::new_bool_param(ta::TRIM_INTRA_VALUE_WHITESPACE, d)
    }

    fn new_time_meas_pattern_param(evaled: bool) -> Self {
        let path = types_config_path("TimeMeasNamePattern");
        let inner_pytype = PyStr::new_regexp().rstype(path);
        let d = format!(
            "A pattern to match the {PNN} of the time measurement. \
             A blank string will be interpreted as 'no pattern'."
        );
        let pytype = if evaled {
            PyType::from(inner_pytype)
        } else {
            PyAlias::new_selector(inner_pytype).into()
        };
        Self::new_param(ta::TIME_MEAS_PATTERN, pytype, d)
            .def(DocDefault::Str(tc::TIME_MEAS_NAME_PATTERN_DEFAULT.into()))
    }

    fn new_allow_missing_time_param() -> Self {
        let d = "Choose what to do when time measurement is be missing.";
        let exc = PyreflowError::Relational;
        Self::new_tri_flag_param(ta::ALLOW_MISSING_TIME, true, "AllowMissingTime", d, exc)
    }

    fn new_add_missing_timestep_param() -> Self {
        let d = format!(
            "Set {TIMESTEP} if it is not present and required. \
             This will do nothing on FCS2.0 files since this version \
             does not specify {TIMESTEP}."
        );
        let pt = PyOpt::new1(PyAlias::new_timestep());
        Self::new_param(ta::ADD_MISSING_TIMESTEP, pt, d).def_auto()
    }

    fn new_force_linear_scale_param() -> Self {
        let path = types_config_path("ForceLinearScale");
        let pt = PyAlias::new_py(["typing"], "ForceLinearScale").rstype(path);
        let d = format!(
            "Force {PNE} to be linear for certain measurements. \
             Affected measurements will never fail."
        );
        Self::new_param(ta::FORCE_LINEAR_SCALE, pt, d).def_str(tc::ForceLinearScale::first_str())
    }

    fn new_ignore_time_optical_keys_param() -> Self {
        let p = PyList::new(
            PyAlias::new_optical_only_key(),
            Some(types_config_path("OpticalOnlyKeys")),
            None,
        );
        let d = format!(
            "Ignore optical keys in temporal measurement. These keys are \
             {PNG} which is explicitly forbidden by the standard but \
             allowed in this library to be set to {noop} (noop), or \
             others which are nonsensical for time measurements but are not \
             explicitly forbidden in the the standard (such as {pnl}). \
             Provided keys are the string after the {pn} in the {pnx} \
             keywords.",
            pnl = fcs_kw(sk::PNL),
            noop = code("1.0"),
            pn = code_str("Pn"),
            pnx = code_str("PnX"),
        );
        Self::new_param(ta::IGNORE_OPTICAL_ONLY_KEYS, p, d).def_auto()
    }

    fn new_process_time_optical_keys_param() -> Self {
        let d = format!(
            "Choose how to handle optical keys found in temporal measurements. \
             Does nothing unless keys are specified in {other_arg}.",
            other_arg = arg(ta::IGNORE_OPTICAL_ONLY_KEYS),
        );
        let path = types_config_path("ProcessOpticalOnlyKeys");
        let pt = PyAlias::new_py(["typing"], "ProcessOpticalOnlyKeys").rstype(path);
        Self::new_param(ta::PROCESS_OPTICAL_ONLY_KEYS, pt, d)
            .def_str(tc::ProcessOpticalOnlyKeys::first_str())
    }

    fn new_spillover_meas_mode_param() -> Self {
        let d = format!(
            "Choose how to interpret measurement strings in {spillover}.",
            spillover = Kw::Spillover.kw(),
        );
        let path = types_config_path("SpilloverMeasurementMode");
        let pt = PyAlias::new_py(["typing"], "SpilloverMeasurementMode").rstype(path);
        Self::new_param(ta::SPILLOVER_MEASUREMENT_MODE, pt, d)
            .def_str(tc::SpilloverMeasurementMode::first_str())
    }

    fn new_date_pattern_param(evaled: bool) -> Self {
        let d = format!(
            "If supplied, will be used as an alternative pattern when parsing \
             {DATE}. If not supplied, {DATE} will be parsed according to \
             the standard pattern which is {pat}.",
            pat = code_str(tc::DEFAULT_DATE_FORMAT),
        );

        let inner = PyOpt::new1(PyStr::new_date_pattern());
        let pt = if evaled {
            PyType::from(inner)
        } else {
            PyAlias::new_selector(inner).into()
        };
        Self::new_param(ta::DATE_PATTERN, pt, d).def_auto()
    }

    fn new_datetime_pattern_param(evaled: bool) -> Self {
        let d = format!(
            "If supplied, will be used as an alternative pattern when parsing \
             {BEGINDATETIME} and {ENDDATETIME}. The pattern must follow the \
             format outlined in {CHRONO_REF}. If not supplied, these will \
             be parsed as ISO timestamps with optional timezone."
        );
        let inner = PyOpt::new1(PyStr::default());
        let pt = if evaled {
            PyType::from(inner)
        } else {
            PyAlias::new_selector(inner).into()
        };
        Self::new_param(ta::DATETIME_PATTERN, pt, d).def_auto()
    }

    fn new_last_modified_pattern_param(evaled: bool) -> Self {
        let d = format!(
            "If supplied, will be used as an alternative pattern when parsing \
             {last_mod}. The pattern must follow the format outlined in \
             {CHRONO_REF}. If not supplied, these will be parsed according to \
             the default pattern which is {pat} possibly with centiseconds after.",
            pat = code_str(tc::DEFAULT_LAST_MODIFIED_FORMAT),
            last_mod = fcs_kw(sk::LAST_MODIFIED),
        );
        let inner = PyOpt::new1(PyStr::default());
        let pt = if evaled {
            PyType::from(inner)
        } else {
            PyAlias::new_selector(inner).into()
        };
        Self::new_param(ta::LAST_MODIFIED_PATTERN, pt, d).def_auto()
    }

    fn new_allow_other_feature_param() -> Self {
        let d = format!(
            "If {TRUE}, allow {PNFEATURE} to be a value other than \
             {FEATURE_AREA_STR}, {FEATURE_WIDTH_STR}, or {FEATURE_HEIGHT_STR}."
        );
        Self::new_bool_param(ta::ALLOW_OTHER_FEATURE, d)
    }

    fn new_time_pattern_param(version: Option<Version>, evaled: bool) -> Self {
        let fmt2_0 = code_str(tc::DEFAULT_TIME_FORMAT_2_0);
        let fmt3_0 = code_str(tc::DEFAULT_TIME_FORMAT_3_0);
        let fmt3_1 = code_str(tc::DEFAULT_TIME_FORMAT_3_1);

        // format arg description
        let std_pat = match version {
            None => format!("{fmt2_0} for 2.0, {fmt3_0} for 3.0 and {fmt3_1} for 3.1 and up"),
            Some(Version::FCS2_0) => fmt2_0,
            Some(Version::FCS3_0) => fmt3_0,
            _ => fmt3_1,
        };
        let line1 = format!(
            "If supplied, will be used as an alternative pattern when \
             parsing {BTIM} and {ETIM}."
        );
        let line2 = format!(
            "The values {b60} or {b100} may be used to match \
             {TIMEPATTERN_NAME3_0} or {TIMEPATTERN_NAME3_1} respectively.",
            b60 = code_str(tc::BASE60_SECOND_SPEC),
            b100 = code_str(tc::BASE100_SECOND_SPEC),
        );
        let line3 = format!(
            "If not supplied, {BTIM} and {ETIM} will be parsed \
             according to the standard pattern which is {std_pat}.",
        );
        let arg_desc = [line1, line2, line3].into_iter().join(" ");

        let inner = PyOpt::new1(PyStr::new_time_pattern());
        let pt = if evaled {
            PyType::from(inner)
        } else {
            PyAlias::new_selector(inner).into()
        };
        Self::new_param(ta::TIME_PATTERN, pt, arg_desc).def_auto()
    }

    fn new_process_pseudostandard_param() -> Self {
        let d = format!(
            "Process non-standard keywords with a leading {DOLLAR_STR}. The \
             presence of such keywords often means the version in {HEADER} \
             is incorrect."
        );
        Self::new_proc_kw_fail(ta::PROCESS_PSEUDOSTANDARD, "ProcessPseudostandard", d)
    }

    fn new_process_hyper_par_param() -> Self {
        let d = format!("Process measurement keywords whose index is greater than {PAR}.");
        Self::new_proc_kw_fail(ta::PROCESS_HYPER_PAR, "ProcessHyperPar", d)
    }

    fn new_process_other_version_param() -> Self {
        let d = "Process standard keywords from different FCS versions.";
        Self::new_proc_kw_fail(ta::PROCESS_OTHER_VERSION, "ProcessOtherVersion", d)
    }

    fn new_process_extra_timestep_param() -> Self {
        let d = format!(
            "Process {TIMESTEP} to be present which may indicate \
             a time measurement is present but not identified."
        );
        Self::new_proc_kw_fail(ta::PROCESS_EXTRA_TIMESTEP, "ProcessExtraTimestep", d)
    }

    fn new_process_optional_failure() -> Self {
        let d = "Process optional keys which cause an error.";
        Self::new_proc_kw_fail(ta::PROCESS_OPTIONAL_FAILURE, "ProcessOptionalFailure", d)
    }

    fn new_fix_log_scale_offsets_param() -> Self {
        let d = format!(
            "If {TRUE} fix log-scale {PNE} and keywords which have zero offset \
             (ie {x_zero} where {x} is non-zero).",
            x_zero = code("<X>,0.0"),
            x = code("X"),
        );
        Self::new_bool_param(ta::FIX_LOG_SCALE_OFFSETS, d)
    }

    fn new_disallow_localtime_param() -> Self {
        let d = format!(
            "If {TRUE}, require that {BEGINDATETIME} and {ENDDATETIME} \
             have a timezone if provided. This is not required by the \
             standard, but not having a timezone is ambiguous since the \
             absolute value of the timestamp is dependent on localtime and \
             therefore is location-dependent. Only affects FCS 3.2."
        );
        Self::new_bool_param(ta::DISALLOW_LOCALTIME, d)
    }

    fn new_int_width_override_param() -> Self {
        let d = format!("Override {PNB}. Only affects integer layouts in FCS 2.0/3.0.");
        let path = types_config_path("IntWidthOverride");
        let pt = PyAlias::new_py(["typing"], "IntWidthOverride").rstype(path);
        Self::new_param(ta::INT_WIDTH_OVERRIDE, pt, d)
            .def_str(tc::FIX_INT_WIDTH_NEVER_LEVEL.as_str())
    }

    fn new_byteord_override_param() -> Self {
        let d = format!("Override {BYTEORD}. Only affects integer layouts in FCS 2.0/3.0.");
        let path = types_config_path("ByteordOverride");
        let pt = PyAlias::new_py(["typing"], "ByteordOverride").rstype(path);
        Self::new_param(ta::BYTEORD_OVERRIDE, pt, d)
            .def_str(tc::BYTEORD_OVERRIDE_NONE_LEVEL.as_str())
    }

    fn new_disallow_range_truncation_param() -> Self {
        let n = ta::DISALLOW_RANGE_TRUNCATION;
        let d = format!(
            "Choose how to handle {PNR} values that need to be truncated \
             to match the number of bytes specified by {PNB} and {DATATYPE}."
        );
        let e = PyreflowError::Relational;
        Self::new_tri_flag_param(n, false, "DisallowRangeTrunc", d, e)
    }

    fn new_config_correction_arg(name: &str, what: AnySegment, is_header: bool) -> Self {
        let location = if is_header { HEADER } else { TEXT };
        let d = format!("Corrections for {} offsets in {location}.", what.name());
        Self::new_param(name, PyAlias::new_correction(what, is_header), d).def_auto()
    }

    fn new_text_correction_param() -> Self {
        Self::new_config_correction_arg(ta::TEXT_CORR, AnySegment::PrimaryTEXT, true)
    }

    fn new_data_correction_param() -> Self {
        Self::new_config_correction_arg(ta::DATA_CORR, AnySegment::Data, true)
    }

    fn new_analysis_correction_param() -> Self {
        Self::new_config_correction_arg(ta::ANALYSIS_CORR, AnySegment::Analysis, true)
    }

    fn new_other_corrections_param() -> Self {
        Self::new_param(
            ta::OTHER_CORRS,
            PyList::new1(PyAlias::new_correction(AnySegment::Other, true)),
            format!(
                "Corrections for {OTHER} offsets if they exist. Each correction will \
                 be applied in order. If an offset does not need to be corrected, \
                 use {zero_zero}. This will not affect the number of {OTHER} segments \
                 that are read; this is controlled by {max_other}.",
                zero_zero = code("(0,0)"),
                max_other = arg(ta::MAX_OTHER),
            ),
        )
        .def_auto()
    }

    fn new_max_other_param() -> Self {
        let desc = format!(
            "Maximum number of {OTHER} segments that can be parsed. \
             {NONE} means limitless."
        );
        Self::new_opt_param(ta::MAX_OTHER, RsInt::Usize, desc)
    }

    fn new_other_width_param() -> Self {
        let pt = PyInt::new_other_width();
        let desc = format!("Width (in bytes) to use when parsing {OTHER} offsets.");
        Self::new_param(ta::OTHER_WIDTH, pt, desc).def(DocDefault::Int(8))
    }

    fn new_guess_other_width_param() -> Self {
        let path = types_config_path("GuessOtherWidth");
        let pt = PyAlias::new_py(["typing"], "GuessOtherWidth").rstype(path);
        let d = format!(
            "Guess the width of {OTHER} segments. Non-fatal failure to guess \
             width will fall back to ``8`` or whatever was given in {other_arg}",
            other_arg = arg(ta::OTHER_WIDTH),
        );
        Self::new_param(ta::GUESS_OTHER_WIDTH, pt, d).def_str(tc::GuessOtherWidth::first_str())
    }

    // this only matters for 3.0+ files
    fn new_squish_offsets_param() -> Self {
        let d = format!(
            "If {TRUE} and a segment's ending offset is zero, treat entire \
             offset as empty. This might happen if the ending offset is longer \
             than 8 digits, in which case it must be written in {TEXT}. If this \
             happens, the standards mandate that both offsets be written to \
             {TEXT} and that the {HEADER} offsets be set to {empty}, so only \
             writing one is an error unless this flag is set. This should only \
             happen in FCS 3.0 files and above.",
            empty = code("0,0"),
        );
        Self::new_bool_param(ta::SQUISH_OFFSETS, d)
    }

    fn new_allow_pseudoempty_param() -> Self {
        let d = format!(
            "If {TRUE}, allow offsets like {x_x_minus_one}. Some files \
             will denote an \"empty\" offset as {fake_empty0} or {fake_empty1000}, \
             which is logically correct since the last offset points to the \
             last byte, thus {empty} is actually 1 byte long. If this flat \
             is set, such offsets will be treated as if they were {empty}.",
            x_x_minus_one = code("X,X-1"),
            fake_empty0 = code("0,-1"),
            fake_empty1000 = code("1000,999"),
            empty = code("0,0"),
        );
        Self::new_bool_param(ta::ALLOW_PSEUDOEMPTY, d)
    }

    fn new_dataset_overflow_limit_param() -> Self {
        let d = format!(
            "Limit by which offsets can be truncated if they exceed end of file or {NEXTDATA}."
        );
        Self::new_param(ta::DATASET_OVERFLOW_LIMIT, PyInt::new_nbytes(), d).def_auto()
    }

    fn new_overlap_correction_limit_param() -> Self {
        let d = "Limit by which ending segment offset can be truncated if \
                 they overlap another offset.";
        Self::new_param(ta::OVERLAP_CORRECTION_LIMIT, PyInt::new_nbytes(), d).def_auto()
    }

    fn new_data_remainder_limit_param() -> Self {
        let d = format!(
            "Limit by which ending {DATA} offset can be truncated if \
             its length modulo event width produces a remainder."
        );
        Self::new_param(ta::DATA_REMAINDER_LIMIT, PyInt::new_nbytes(), d).def_auto()
    }

    fn new_version_override() -> Self {
        let d = format!("Override the FCS version as seen in {HEADER}.");
        Self::new_opt_param(ta::VERSION_OVERRIDE, PyAlias::new_version_override(), d)
    }

    fn new_supp_text_correction() -> Self {
        Self::new_config_correction_arg(ta::SUPP_TEXT_COR, AnySegment::SuppTEXT, false)
    }

    fn new_nextdata_correction() -> Self {
        let d = format!("Correction for {NEXTDATA}.");
        Self::new_param(ta::NEXTDATA_COR, PyInt::new_int(RsInt::I32), d).def_auto()
    }

    fn new_allow_duplicate_supp_text() -> Self {
        let n = ta::ALLOW_DUPLICATED_SUPP_TEXT;
        let d = format!(
            "Choose what happens if supplemental {TEXT} offsets overlap the \
             primary {TEXT} offsets from {HEADER} or {HEADER}. The offsets \
             will not be used if an overlap is found."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowDuplicatedSuppTEXT", d, e)
    }

    fn new_process_supp_text() -> Self {
        let d = format!("Choose how to process supplemental {TEXT} offsets.");
        Self::new_param(ta::PROCESS_SUPP_TEXT, PyAlias::new_process_supp_text(), d)
            .def_str(tc::ProcessSuppText::first_str())
    }

    fn new_delim_escape_mode() -> Self {
        let path = types_config_path("DelimEscapeMode");
        let d = format!("Determine how to escape delims in {TEXT}.");
        let pt = PyAlias::new_py(["typing"], "DelimEscapeMode").rstype(path);
        Self::new_param(ta::DELIM_ESCAPE_MODE, pt, d).def_str(tc::DelimEscapeMode::first_str())
    }

    fn new_allow_non_ascii_delim() -> Self {
        let n = ta::ALLOW_NON_ASCII_DELIM;
        let d = "Choose how to handle non-ASCII delimiters (outside 1-126).";
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowNonAsciiDelim", d, e)
    }

    fn new_allow_even_delims() -> Self {
        let n = ta::ALLOW_EVEN_DELIMS;
        let d = format!("Choose what happens if {TEXT} has an even number of delimiters.");
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowEvenDelims", d, e)
    }

    fn new_allow_nonunique() -> Self {
        let d = format!(
            "Choose how to handle non-unique keys in {TEXT}. In such cases, \
             only the first will be used regardless of this setting."
        );
        let e = PyreflowError::ParseKey;
        Self::new_tri_flag_param(ta::ALLOW_NONUNIQUE, true, "AllowNonunique", d, e)
    }

    fn new_allow_odd_tokens() -> Self {
        let d = format!(
            "Choose what happens if {TEXT} contains an odd number of tokens. \
             The last 'dangling' token will be dropped regardless."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(ta::ALLOW_ODD_TOKENS, true, "AllowOddTokens", d, e)
    }

    fn new_allow_empty_keys() -> Self {
        let d = "Choose what happens if any keys are blank. Only relevant if \
                 if delimiters are unescaped.";
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(ta::ALLOW_EMPTY_KEYS, true, "AllowEmptyKeys", d, e)
    }

    fn new_allow_delim_at_boundary() -> Self {
        let n = ta::ALLOW_DELIM_AT_BOUNDARY;
        let d = "Choose what happens if there are delimiters at token boundaries. \
                 The FCS standard forbids this because it is impossible to tell \
                 if such delimiters belong to the previous or the next token. \
                 Consequently, delimiters at boundaries will be dropped regardless \
                 of this flag. Only relevant if delimiters are escaped.";
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowDelimAtBoundary", d, e)
    }

    fn new_use_encoding() -> Self {
        let d = format!("Choose how to interpret characters in {TEXT}.");
        let path = types_config_path("UseEncoding");
        let pt = PyAlias::new_py(["typing"], "UseEncoding").rstype(path);
        Self::new_param(ta::USE_ENCODING, pt, d).def_str(tc::UseEncoding::first_str())
    }

    fn new_allow_non_ascii_keys() -> Self {
        let n = ta::ALLOW_NON_ASCII_KEYS;
        let d = format!(
            "Choose how to handle non-ASCII keys. This only applies to \
             non-standard keywords, as all standardized keywords may only \
             contain letters, numbers, and start with {DOLLAR_STR}. Regardless, all \
             compliant keys must only have ASCII."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowNonAsciiKeywords", d, e)
    }

    fn new_allow_non_utf8_values() -> Self {
        let d = format!(
            "Choose what happens if non-UTF8 characters are in {TEXT}. \
             Tokens with such characters will be dropped regardless."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param("allow_non_utf8_values", true, "AllowNonUtf8", d, e)
    }

    fn new_allow_missing_supp_text() -> Self {
        let n = ta::ALLOW_MISSING_SUPP_TEXT;
        let d = format!(
            "Choose how to handle supplemental missing {TEXT} offsets in \
             primary {TEXT}."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowMissingSuppTEXT", d, e)
    }

    fn new_allow_supp_text_own_delim() -> Self {
        let n = ta::ALLOW_SUPP_TEXT_OWN_DELIM;
        let d = format!(
            "Choose what happens if supplemental {TEXT} has a different \
             delimiter compared to primary {TEXT}."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowSuppTEXTOwnDelim", d, e)
    }

    fn new_allow_missing_nextdata() -> Self {
        let n = ta::ALLOW_MISSING_NEXTDATA;
        let d = format!(
            "Choose how to handle missing {NEXTDATA}. This is a required \
             keyword in all versions. However, most files only have one dataset \
             in which case this keyword is meaningless."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowMissingNextdata", d, e)
    }

    fn new_trim_value_whitespace() -> Self {
        let d = "Trim whitespace from beginning and end of all values. This may \
                 create blank values if the starting string is entirely whitespace.";
        let path = types_config_path("TrimValueWhitespace");
        let pt = PyAlias::new_py(["typing"], "TrimValueWhitespace").rstype(path);
        Self::new_param(ta::TRIM_VALUE_WHITESPACE, pt, d)
            .def_str(tc::TrimValueWhitespace::first_str())
    }

    fn new_ignore_standard_keys() -> Self {
        let d = format!(
            "Remove standard keys from {TEXT}. The leading {DOLLAR_STR} \
             is implied so do not include it."
        );
        Self::new_std_key_patterns_param(ta::IGNORE_STD_KEYS, d, true)
    }

    fn new_promote_to_standard() -> Self {
        let d = format!("Promote nonstandard keys to standard keys in {TEXT}.");
        Self::new_std_key_patterns_param(ta::PROMOTE_TO_STD, d, false)
    }

    fn new_demote_from_standard() -> Self {
        let d = format!("Demote nonstandard keys from standard keys in {TEXT}.");
        Self::new_std_key_patterns_param(ta::DEMOTE_FROM_STD, d, true)
    }

    fn new_std_key_patterns_param(argname: &str, desc: impl fmt::Display, dollar: bool) -> Self {
        let inner = PyAlias::new_std_key_patterns(dollar);
        let pt = PyAlias::new_appendable_selector(inner);
        let full_desc = format!(
            "{desc} Values that start and end with {delim} will be interpreted \
             as a regexp-like pattern where '[n-m]' matches indices from 'n' to \
             'm' (inclusive to exclusive) in such cases {delim} is not \
             interpreted as a delimiter.",
            delim = code_str(PATTERN_DELIMITER),
        );
        Self::new_param(argname, pt, full_desc).def_auto()
    }

    fn new_rename_standard_keys() -> Self {
        let inner = PyAlias::new_key_pairs();
        let pt = PyAlias::new_appendable_selector(inner);
        let d = format!(
            "Rename standard keys in {TEXT}. Keys matching the first part of \
             the pair will be replaced by the second. Comparisons are case \
             insensitive."
        );
        Self::new_param(ta::RENAME_STD_KEYS, pt, d).def_auto()
    }

    fn new_replace_standard_key_values() -> Self {
        let inner = PyAlias::new_std_key_values();
        Self::new_param(
            ta::REPLACE_STD_KEY_VALS,
            PyAlias::new_appendable_selector(inner),
            format!(
                "Replace values for standard keys in {TEXT}. Comparisons are case \
                 insensitive. The leading {DOLLAR_STR} is implied so do not include it."
            ),
        )
        .def_auto()
    }

    fn new_substitute_standard_key_values() -> Self {
        let d = format!(
            "Apply sed-like substitution operation on matching standard keys. \
             The leading {DOLLAR_STR} is implied when matching keys. \
             Keys that start and end with {delim} will be interpreted \
             as a regexp-like pattern where '[n-m]' matches indices from 'n' to \
             'm' (inclusive to exclusive) in such cases {delim} is not \
             interpreted as a delimiter.",
            delim = code_str(PATTERN_DELIMITER),
        );
        let p = PyAlias::new_appendable_selector(PyAlias::new_sub_patterns());
        Self::new_param(ta::SUB_STD_KEY_VALS, p, d).def_auto()
    }

    fn new_append_standard_keywords() -> Self {
        let inner = PyAlias::new_std_key_values();
        Self::new_param(
            ta::APPEND_STD_KEYWORDS,
            PyAlias::new_appendable_selector(inner),
            format!(
                "Append standard key/value pairs to {TEXT}. All keys and values \
                 will be included as they appear here. The leading {DOLLAR_STR} \
                 is implied so do not include it."
            ),
        )
        .def_auto()
    }

    fn new_promote_all_to_std_param() -> Self {
        let d = format!(
            "Promote all non-standard keywords to standard. \
             Only keywords that are part of a given standard will be promoted. \
             For instance, {cytns} will become {cyt}, but {spillns} will not \
             become {spill} as the latter is not a valid standard keyword in any \
             version. This will take precedence over {other}.",
            cytns = code_str(sk::CYT_KW),
            cyt = code_str(sk::CYT),
            spillns = code_str("SPILL"),
            spill = code_str("$SPILL"),
            other = arg(ta::PROMOTE_TO_STD)
        );
        Self::new_bool_param(ta::PROMOTE_ALL_TO_STD, d)
    }

    fn new_allow_repair_non_unique_param() -> Self {
        let n = ta::ALLOW_REPAIR_NON_UNIQUE;
        let d = "Choose how to handle key collisions when repairing keywords. \
                 Non-unique keywords will not be kept in the final FCS file since \
                 each list of standard and non-standard keywords must be unique.";
        let e = PyreflowError::Config;
        Self::new_tri_flag_param(n, true, "AllowRepairNonUnique", d, e)
    }

    fn new_text_data_correction_param() -> Self {
        Self::new_config_correction_arg(ta::TEXT_DATA_CORR, AnySegment::Data, false)
    }

    fn new_text_analysis_correction_param() -> Self {
        Self::new_config_correction_arg(ta::TEXT_ANALYSIS_CORR, AnySegment::Analysis, false)
    }

    fn new_ignore_text_data_offsets_param() -> Self {
        let d = format!("If {TRUE} ignore {DATA} offsets in {TEXT}");
        Self::new_bool_param(ta::IGNORE_TEXT_DATA_OFFSETS, d)
    }

    fn new_ignore_text_analysis_offsets_param() -> Self {
        let d = format!("If {TRUE} ignore {ANALYSIS} offsets in {TEXT}");
        Self::new_bool_param(ta::IGNORE_TEXT_ANALYSIS_OFFSETS, d)
    }

    fn new_allow_header_text_offset_mismatch_param() -> Self {
        let exc = PyreflowError::FileLayout.fmt_ref();
        let n = ta::ALLOW_HEADER_TEXT_OFFSET_MISMATCH;
        let d = format!(
            "Choose what to do if {HEADER} and {TEXT} offsets are different. \
             Exception will be {exc} if emitted.",
        );
        let path = types_config_path("AllowHeaderTEXTOffsetMismatch");
        let pt = PyAlias::new_py(["typing"], "AllowHeaderTextOffsetMismatch").rstype(path);
        Self::new_param(n, pt, d).def_str(tc::AllowHeaderTEXTOffsetMismatch::first_str())
    }

    fn new_allow_missing_required_offsets_param(version: Option<Version>) -> Self {
        let n = ta::ALLOW_MISSING_REQUIRED_OFFSETS;
        let s = match version {
            Some(Version::FCS3_2) => DATA.into(),
            Some(_) => format!("{DATA} and {ANALYSIS}"),
            None => format!("{DATA} and {ANALYSIS} (3.1 or lower)"),
        };
        let d = format!(
            "Choose what happens when required {s} offsets in {TEXT} are be missing. \
             If missing, fall back to offsets from {HEADER}."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowMissingRequiredOffsets", d, e)
    }

    fn new_allow_uneven_event_width_param() -> Self {
        let n = ta::ALLOW_UNEVEN_EVENT_WIDTH;
        let d = format!(
            "Choose what to do when event width does not perfectly divide length \
             of {DATA}. Does not apply to delimited ASCII data schema."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowUnevenEventWidth", d, e)
    }

    fn new_allow_tot_mismatch_param() -> Self {
        let d = format!(
            "Choose what happens when {TOT} does not match number of events as \
             computed by the event width and length of {DATA}. \
             Does not apply to delimited ASCII data schema."
        );
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(ta::ALLOW_TOT_MISMATCH, true, "AllowTotMismatch", d, e)
    }

    fn new_over_bitmask_action() -> Self {
        let n = ta::OVER_BITMASK_ACTION;
        let d =
            format!("Choose what to do with event integer values in {DATA} which exceed bitmask.");
        let path = types_config_path("OverBitmaskAction");
        let pt = PyAlias::new_py(["typing"], "OverLimitAction").rstype(path);
        Self::new_param(n, pt, d).def_str(tc::OVER_LIMIT_ACTION_TRUNCATE_WARN_LEVEL.as_str())
    }

    fn new_allow_over_bitmask() -> Self {
        let n = ta::ALLOW_OVER_BITMASK;
        let d =
            format!("Choose how to report integer event values in {DATA} which exceed bitmask.");
        let e = PyreflowError::EventData;
        Self::new_tri_flag_param(n, true, "AllowOverBitmask", d, e)
    }

    fn new_disallow_over_range() -> Self {
        let n = ta::DISALLOW_OVER_RANGE;
        let d = format!("Choose how to report event values in {DATA} which exceed {PNR}.");
        let e = PyreflowError::EventData;
        Self::new_tri_flag_param(n, false, "DisallowOverRange", d, e)
    }

    fn new_over_range_action() -> Self {
        let n = ta::OVER_RANGE_ACTION;
        let d = format!("Choose what to do with event values in {DATA} which exceed {PNR}.");
        let path = types_config_path("OverRangeAction");
        let pt = PyAlias::new_py(["typing"], "OverLimitAction").rstype(path);
        Self::new_param(n, pt, d).def_str(tc::OVER_LIMIT_ACTION_WARN_LEVEL.as_str())
    }

    fn new_read_intra_segment_dark_bytes_param() -> Self {
        let d = format!("If {TRUE} read bytes which are between segments.");
        Self::new_bool_param(ta::READ_INTRA_SEGMENT_DARK_BYTES, d)
    }

    fn new_read_post_dataset_dark_bytes_param() -> Self {
        let d =
            format!("If {TRUE} read bytes between the end of the current dataset and the next.");
        Self::new_bool_param(ta::READ_POST_DATASET_DARK_BYTES, d)
    }

    fn new_row_buffer_size_param(is_reader: bool) -> Self {
        let (act, n) = if is_reader {
            ("read", ta::ROW_BUFFER_SIZE)
        } else {
            ("write", ta::W_ROW_BUFFER_SIZE)
        };
        let d = format!(
            "Set the size in bytes for the internal buffer used to {act} {DATA}. \
             This is a performance parameter that balances read syscalls (too low) \
             and cache misses (too high). It should generally be 90% of the CPU's \
             L1D cache size."
        );
        let path = parse_quote!(fireflow_types::row_buffer_size::RowBufferSize);
        let pt = PyInt::new_int(RsInt::Usize).rstype(path);
        let def = NonZeroUsize::from(RowBufferSize::default()).get();
        Self::new_param(n, pt, d).def(DocDefault::Int(def))
    }

    fn new_allow_missing_crc_param() -> Self {
        let n = ta::ALLOW_MISSING_CRC;
        let d = "Choose what to do when CRC is missing from the end of a dataset.";
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowMissingCRC", d, e)
    }

    fn new_allow_mismatch_crc_param() -> Self {
        let n = ta::ALLOW_MISMATCH_CRC;
        let d = "Choose what to do when computed CRC and CRC at the end of a \
                 dataset do not match.";
        let e = PyreflowError::FileLayout;
        Self::new_tri_flag_param(n, true, "AllowMismatchCRC", d, e)
    }

    fn new_compute_crc_param() -> Self {
        let n = ta::COMPUTE_CRC;
        let d = "Choose when to compute the CRC for a dataset.";
        let path = types_config_path("ComputeCRC");
        let pt = PyAlias::new_py(["typing"], "ComputeCRC").rstype(path);
        Self::new_param(n, pt, d).def_str(tc::COMPUTE_CRC_NEVER_LEVEL.as_str())
    }

    fn new_warnings_are_errors_param() -> Self {
        let d = format!("If {TRUE} all warnings will be regarded as errors.");
        Self::new_bool_param(ta::WARNINGS_ARE_ERRORS, d)
    }

    fn new_hide_warnings_param() -> Self {
        Self::new_bool_param(ta::HIDE_WARNINGS, format!("If {TRUE} hide all warnings."))
    }

    fn as_pydantic_field(&self) -> String {
        // It just turns out that the pydantic field is exactly the same as the
        // stub
        self.arg_stub()
    }
}

impl DocDefault {
    fn as_value(&self, pytype: &ArgPyType) -> (String, TokenStream2) {
        let err = || {
            panic!(
                "Arg type '{}' does not match default type '{}'",
                pytype,
                self.as_type()
            )
        };
        let rs_def = pytype.doc_rs_default();
        let py_str = |s| format!("\"{s}\"");
        let py_float = |s| format!("{s:?}");
        match (self, pytype) {
            (Self::Auto, _) => (pytype.doc_text_default(), rs_def),
            (Self::Float(x), PyType::Float(_)) => (py_float(x), rs_def),
            (Self::Int(x), PyType::Int(_)) => (x.to_string(), rs_def),
            (Self::Str(x), PyType::Str(_)) => (py_str(x), rs_def),
            (dt, PyType::Option(pt)) => match (dt, &pt.inner) {
                (Self::Int(x), PyType::Int(y)) => (x.to_string(), y.doc_rs_default()),
                (Self::Float(x), PyType::Float(y)) => (py_float(x), y.doc_rs_default()),
                (Self::Str(x), PyType::Str(y)) => (py_str(x), y.doc_rs_default()),
                _ => err(),
            },
            (dt, PyType::Union(pt)) => match (dt, &pt.head0) {
                (Self::Int(x), PyType::Int(_)) => (x.to_string(), rs_def),
                (Self::Float(x), PyType::Float(_)) => (py_float(x), rs_def),
                (Self::Str(x), PyType::Str(_)) => (py_str(x), rs_def),
                _ => err(),
            },
            (dt, PyType::PyAlias(pt)) => match dt {
                Self::Int(x) => (x.to_string(), pt.rs_default()),
                Self::Float(x) => (py_float(x), pt.rs_default()),
                Self::Str(x) => (py_str(x), pt.rs_default()),
                Self::Auto => err(),
            },
            _ => err(),
        }
    }

    // for error reporting
    fn as_type(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Str(_) => "str",
            Self::Float(_) => "float",
            Self::Int(_) => "int",
        }
    }
}

impl ClassDocString {
    fn new_class(summary: impl fmt::Display) -> Self {
        Self::new(summary.to_string(), vec![], vec![], ())
    }

    fn into_impl_class<F>(
        self,
        name: impl fmt::Display,
        path: &Path,
        constr: F,
        subclass: Option<&'static str>,
    ) -> (Ident, TokenStream2)
    where
        F: FnOnce(TokenStream2) -> TokenStream2,
    {
        let (pyname, wrapped) = self.as_impl_wrapped(&name, path);
        let stub = self.impl_class_stub(&name, true, subclass);
        let sig = self.sig();
        let get_set_methods = self.quoted_methods();
        let new = constr(self.fun_args());
        let s = quote! {
            #wrapped

            #stub

            #[pymethods]
            impl #pyname {
                #sig
                #[new]
                #new

                #get_set_methods

                // allow all classes to be deepcopy-ed
                fn __deepcopy__(&self, _memo: &Bound<'_, pyo3::PyAny>) -> Self {
                    self.clone()
                }
            }
        };
        (pyname, s)
    }

    fn as_impl_wrapped(&self, name: impl fmt::Display, path: &Path) -> (Ident, TokenStream2) {
        let doc = self.doc();
        let n = name.to_string();
        let pyname = format_ident!("Py{name}");
        let q = quote! {
            // pyo3 currently cannot add docstrings to __new__ methods, see
            // https://github.com/PyO3/pyo3/issues/4326
            //
            // workaround, put them on the structs themselves, which works but has the
            // disadvantage of being not next to the method def itself
            #doc
            #[pyclass(name = #n, eq)]
            #[derive(Clone, From, Into, PartialEq)]
            pub struct #pyname(#path);
        };
        (pyname, q)
    }

    fn impl_class_stub(
        &self,
        name: impl fmt::Display,
        make_new: bool,
        subclass: Option<&'static str>,
    ) -> TokenStream2 {
        let base = format!("@final\nclass {name}");
        let class_def = if let Some(sub) = subclass {
            format!("{base}({sub}):")
        } else {
            format!("{base}:")
        };
        // ASSUME "Self" and "Any" will be imported from typing
        let args = self.args.iter().map(AnyDocArg::arg_stub).join(",");
        let constructor = make_new.then(|| format!("def __new__(cls, {args}) -> Self: ..."));
        let deepcopy = "def __deepcopy__(self, memo: Any) -> Self: ...";
        let contents = self.args.iter().flat_map(AnyDocArg::attribute_stub);
        let inner_lines = constructor
            .into_iter()
            .chain(once(deepcopy.into()))
            .chain(contents)
            .map(|s| format!("    {s}"));
        let pyname = format!("Py{name}");
        let stubname = format_ident!("{}_CLASS_STUB", pyname.to_uppercase());
        let stub = once(class_def).chain(inner_lines).join("\n");
        decl_class_stub_data(&stubname, &stub, &pyname)
    }
}

impl MethodDocString {
    fn new_method(summary: impl fmt::Display) -> Self {
        Self::new(summary.to_string(), vec![], vec![], None)
    }

    fn returns(self, returns: DocReturn<RetPyType>) -> Self {
        Self::new(self.summary, self.paragraphs, self.args, Some(returns))
    }

    fn impl_method_stub(&self, class: &Ident, name: impl fmt::Display) -> TokenStream2 {
        let classname = class.to_string();
        let stubname = format_ident!(
            "{}_{}_STUB",
            classname.to_uppercase(),
            name.to_string().to_uppercase()
        );
        let stub = function_stub_str(self.returns.as_ref(), Some("self"), &self.args[..], name);
        decl_method_stub_data(&stubname, &stub, &classname)
    }
}

impl IvarDocString {
    fn new_ivar(summary: impl fmt::Display, ret_type: impl Into<ArgPyType>) -> Self {
        Self::new(summary.to_string(), vec![], (), DocReturn::new(ret_type))
    }

    fn ret_desc(self, desc: impl fmt::Display) -> Self {
        Self::new(self.summary, self.paragraphs, (), self.returns.desc(desc))
    }

    fn into_impl_get(
        mut self,
        class: &Ident,
        name: impl fmt::Display,
        f: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> TokenStream2 {
        let stub = self.impl_property_stub(class, &name);
        self.append_summary_or_paragraph("read-only", "This attribute is read-only.");
        let i = format_ident!("{name}");
        let pt = &self.returns.rtype;
        let rt = pt.as_rust_type();
        let body = f(&i, pt);
        let doc = self.doc();
        quote! {
            #stub

            #[pymethods]
            impl #class {
                #doc
                #[getter]
                fn #i(&self) -> #rt {
                    #body
                }
            }
        }
    }

    fn into_impl_get_set(
        mut self,
        class: &Ident,
        name: impl fmt::Display,
        fallible: bool,
        get_fun: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
        set_fun: impl FnOnce(&Ident, &ArgPyType) -> TokenStream2,
    ) -> TokenStream2 {
        let stub = self.impl_attribute_stub(class, &name);
        self.append_summary_or_paragraph("read-write", "This attribute is read-write.");
        let get = format_ident!("{name}");
        let set = format_ident!("set_{get}");
        let pt = &self.returns.rtype;
        let rt = pt.as_rust_type();
        let get_body = get_fun(&get, pt);
        let set_body = set_fun(&get, pt);
        let doc = self.doc();
        let ret = if fallible {
            quote!(PyResult<()>)
        } else {
            quote!(())
        };
        quote! {
            #stub

            #[pymethods]
            impl #class {
                #doc
                #[getter]
                fn #get(&self) -> #rt {
                    #get_body
                }

                #[setter]
                fn #set(&mut self, #get: #rt) -> #ret {
                    #set_body
                }
            }
        }
    }

    // These can be either properties or attributes depending on if a setter is
    // defined.
    fn impl_property_stub(&self, class: &Ident, name: impl fmt::Display) -> TokenStream2 {
        let classname = class.to_string();
        let stubname = format_ident!(
            "{}_{}_STUB",
            classname.to_uppercase(),
            name.to_string().to_uppercase()
        );
        let stub = property_stub_str(&self.returns.rtype, name)
            .into_iter()
            .join("\n");
        decl_propery_stub_data(&stubname, &stub, &classname)
    }

    fn impl_attribute_stub(&self, class: &Ident, name: impl fmt::Display) -> TokenStream2 {
        let classname = class.to_string();
        let stubname = format_ident!(
            "{}_{}_STUB",
            classname.to_uppercase(),
            name.to_string().to_uppercase()
        );
        let stub = format!("{name}: {}", self.returns.rtype.stub_type());
        decl_attr_stub_data(&stubname, &stub, &classname)
    }
}

impl FunDocString {
    fn new_fun(summary: impl fmt::Display) -> Self {
        Self::new(summary.to_string(), vec![], vec![], None)
    }

    fn returns(self, returns: DocReturn<RetPyType>) -> Self {
        Self::new(self.summary, self.paragraphs, self.args, Some(returns))
    }

    fn impl_function_stub(&self, name: impl fmt::Display) -> TokenStream2 {
        let fun_name = name.to_string();
        let stubname = format_ident!("{}_STUB", name.to_string().to_uppercase());
        let stub = function_stub_str(self.returns.as_ref(), None, &self.args[..], name);
        decl_function_stub_data(&stubname, &stub, &fun_name)
    }

    // TODO this is a weird spot for this since we already have a method stub
    // generator. The reason is is here for now is because these methods don't
    // list the self parameter, which makes them just like functions (kinda, in
    // this case it is associated with a class).
    fn impl_classmethod_stub(&self, pyclass: &Ident, name: impl fmt::Display) -> TokenStream2 {
        let pyname = pyclass.to_string();
        let stubname = format_ident!(
            "{}_{}_STUB",
            pyname.to_uppercase(),
            name.to_string().to_uppercase()
        );
        let def = function_stub_str(self.returns.as_ref(), Some("cls"), &self.args[..], name);
        let stub = format!("@classmethod\n{def}");
        decl_classmethod_stub_data(&stubname, &stub, &pyname)
    }
}

impl<A, S> DocString<A, Option<DocReturn<RetPyType>>, S> {
    fn ret_path(&self) -> TokenStream2 {
        self.returns
            .as_ref()
            .map(|x| {
                let inner = x.rtype.as_rust_type().to_token_stream();
                if x.exceptions.is_empty() {
                    inner
                } else {
                    quote!(PyResult<#inner>)
                }
            })
            .unwrap_or(quote!(()))
    }
}

impl<A, R, S> DocString<Vec<A>, R, S> {
    fn arg(mut self, arg: impl Into<A>) -> Self {
        self.args.push(arg.into());
        self
    }

    fn args(mut self, args: impl IntoIterator<Item = impl Into<A>>) -> Self {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Emit typed argument list for use in rust function signature
    fn fun_args(&self) -> TokenStream2
    where
        A: IsDocArg,
    {
        let xs: Vec<_> = self.args.iter().map(IsDocArg::fun_arg).collect();
        quote!(#(#xs),*)
    }

    /// Emit identifiers associated with function arguments
    fn idents(&self) -> TokenStream2
    where
        A: IsDocArg,
    {
        let xs: Vec<_> = self.args.iter().map(IsDocArg::ident).collect();
        quote!(#(#xs),*)
    }

    fn idents_into(&self) -> TokenStream2
    where
        A: IsDocArg,
    {
        let xs: Vec<_> = self.args.iter().map(IsDocArg::ident_into).collect();
        quote!(#(#xs),*)
    }

    /// Emit get/set methods associated with arguments (if any)
    fn quoted_methods(&self) -> TokenStream2
    where
        A: IsMethods,
    {
        let xs: Vec<_> = self.args.iter().map(IsMethods::quoted_methods).collect();
        quote!(#(#xs)*)
    }

    fn has_defaults(&self) -> Option<bool>
    where
        A: IsDocArg,
    {
        self.args
            .iter()
            .skip_while(|p| p.default().is_none())
            .try_fold(false, |has_def, next| {
                match (has_def, next.default().is_some()) {
                    // if we encounter a non-default after at least one
                    // default, return None (error) since this means we
                    // have default args after non-default args.
                    (true, false) => None,
                    (x, y) => Some(x || y),
                }
            })
    }

    fn sig(&self) -> TokenStream2
    where
        A: IsDocArg,
        S: IsSelfArg,
    {
        assert!(
            self.has_defaults().is_some(),
            "non-default args after default args"
        );

        let ps = &self.args;
        let (flat_sig, txt_sig_): (Vec<_>, Vec<_>) = ps
            .iter()
            .map(|a| {
                let n = &a.argname();
                let i = format_ident!("{n}");
                if let Some(d) = a.default() {
                    let (t, r) = d.as_value(a.pytype());
                    (quote! {#i=#r}, format!("{n}={t}"))
                } else {
                    (quote! {#i}, (*n).into())
                }
            })
            .unzip();
        let txt_sig = format!(
            "({})",
            S::ARG
                .into_iter()
                .chain(txt_sig_.iter().map(String::as_str))
                .join(", ")
        );
        quote! {
            #[pyo3(signature = (#(#flat_sig),*))]
            #[pyo3(text_signature = #txt_sig)]
        }
    }
}

impl<A, R, S> DocString<A, R, S> {
    fn para(mut self, paragraph: impl fmt::Display) -> Self {
        self.paragraphs.push(paragraph.to_string());
        self
    }

    fn paras(mut self, paragraphs: impl IntoIterator<Item = impl fmt::Display>) -> Self {
        self.paragraphs
            .extend(paragraphs.into_iter().map(|x| x.to_string()));
        self
    }

    fn doc(&self) -> TokenStream2
    where
        Self: fmt::Display,
    {
        let s = self.to_string();
        quote! {#[doc = #s]}
    }

    fn append_paragraph(&mut self, p: impl fmt::Display) {
        self.paragraphs.extend([p.to_string()]);
    }

    fn append_summary_or_paragraph(&mut self, suffix: impl fmt::Display, para: impl fmt::Display) {
        let new_summary = format!("{} ({suffix}).", self.summary.trim_end_matches('.'));
        if new_summary.len() > MAX_LINE_LEN {
            self.append_paragraph(para);
        } else {
            self.summary = new_summary;
        }
    }

    fn fmt_inner<'a, 'b, F0, F1, F2, F3, I0, I1, I2>(
        &'a self,
        f_args: F0,
        f_return: F1,
        f_args_exc: F2,
        f_return_exc: F3,
        f: &mut fmt::Formatter<'b>,
    ) -> Result<(), fmt::Error>
    where
        F0: FnOnce(&'a A) -> I0,
        F1: FnOnce(&'a R) -> Option<String>,
        F2: FnOnce(&'a A) -> I1,
        F3: FnOnce(&'a R) -> I2,
        I0: Iterator<Item = String> + 'a,
        I1: Iterator<Item = NamedPyException> + 'a,
        I2: Iterator<Item = &'a ReturnPyException> + 'a,
    {
        let ps = self
            .paragraphs
            .iter()
            .map(|s| fmt_docstring_nonparam(s.as_str()));
        let a = f_args(&self.args);
        let r = f_return(&self.returns);
        let rest = ps.chain(a).chain(r).join("\n\n");
        let arg_es = f_args_exc(&self.args).join("\n");
        let ret_es = f_return_exc(&self.returns).join("\n");
        assert!(self.summary.len() <= MAX_LINE_LEN, "summary is too long");
        write!(f, "{}\n\n{rest}\n\n{arg_es}\n\n{ret_es}", self.summary)
    }
}

impl<A, R, S> ToTokens for DocString<Vec<A>, R, S>
where
    Self: fmt::Display,
    A: IsDocArg,
    S: IsSelfArg,
{
    fn to_tokens(&self, tokens: &mut TokenStream2) {
        let doc = self.doc();
        let sig = self.sig();
        quote! {
            #doc
            #sig
        }
        .to_tokens(tokens);
    }
}

impl fmt::Display for ClassDocString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        self.fmt_inner(
            |a| a.iter().map(ToString::to_string),
            |()| None,
            |a| {
                let es = a.iter().flat_map(|x| {
                    x.pytype()
                        .as_exceptions()
                        .into_iter()
                        .map(|e| e.into_named(x.argname()))
                });
                NamedPyException::merge(es).into_iter()
            },
            |()| empty(),
            f,
        )
    }
}

impl fmt::Display for IvarDocString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        self.fmt_inner(
            |()| empty(),
            |r| Some(r.to_string()),
            |()| empty(),
            |r| r.exceptions.iter(),
            f,
        )
    }
}

impl<A: fmt::Display + IsDocArg, S> fmt::Display
    for DocString<Vec<A>, Option<DocReturn<RetPyType>>, S>
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        self.fmt_inner(
            |a| a.iter().map(ToString::to_string),
            |r| r.as_ref().map(ToString::to_string),
            |a| {
                let es = a.iter().flat_map(|x| {
                    x.pytype()
                        .as_exceptions()
                        .into_iter()
                        .map(|e| e.into_named(x.argname()))
                });
                NamedPyException::merge(es).into_iter()
            },
            |r| r.as_ref().map(|x| &x.exceptions).into_iter().flatten(),
            f,
        )
    }
}

impl fmt::Display for NamedPyException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let pn = &self.inner.inner.pyname;
        let ns: Vec<_> = self.names.iter().map(arg).collect();
        let ns_ = fmt_comma_sep_list(&ns[..], "or");
        let n = self.inner.argmod.fmt(&ns_);
        let out = if let Some(d) = self.inner.inner.desc.as_ref() {
            assert!(
                d.contains(ARG_TOKEN),
                "does not contain name ref ('{ARG_TOKEN}'): {d}"
            );
            let dd = d.replace(ARG_TOKEN, &n);
            format!(":raises {pn}: {dd}")
        } else {
            format!(":raises {pn}:")
        };
        write!(f, "{}", fmt_docstring_param(out.as_str()))
    }
}

impl fmt::Display for ReturnPyException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let pn = &self.0.pyname;
        let out = if let Some(d) = self.0.desc.as_ref() {
            format!(":raises {pn}: {d}")
        } else {
            format!(":raises {pn}:")
        };
        write!(f, "{}", fmt_docstring_param(out.as_str()))
    }
}

impl<T: IsArgType> fmt::Display for DocArg<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let ro = match T::readonly() {
            Some(true) => "(read-only) ",
            Some(false) => "(read-write) ",
            None => "",
        };
        let pt = &self.pytype;
        let n = &self.argname;
        let d = self
            .default
            .as_ref()
            .map(|d| d.as_value(pt).0)
            .map_or(self.desc.clone(), |def| {
                format!("{} Defaults to {}.", self.desc, code(def))
            });
        let tn = T::TYPENAME;
        let at = T::ARGTYPE;
        let s0 = fmt_docstring_param(format!(":{at} {n}: {ro}{d}").as_str());
        let s1 = fmt_docstring_param(format!(":{tn} {n}: {pt}").as_str());
        write!(f, "{s0}\n{s1}")
    }
}

// TODO its a bit weird to totally ignore exceptions here, which makes it seem
// like this should be an inner type that wrapped with the stuff pertaining to
// exceptions
impl<T: fmt::Display> fmt::Display for DocReturn<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let t = fmt_docstring_param(format!(":rtype: {}", self.rtype).as_str());
        if let Some(d) = self
            .desc
            .as_ref()
            .map(|d| fmt_docstring_param(format!(":returns: {d}").as_str()))
        {
            write!(f, "{d}\n{t}")
        } else {
            f.write_str(t.as_str())
        }
    }
}

impl<R: Eq + Hash + Clone> fmt::Display for PyAtom<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        match self {
            Self::Str => PyStr::<R>::default().fmt(f),
            Self::Bool => PyBool::<R>::default().fmt(f),
            Self::Bytes => PyBytes::<R>::default().fmt(f),
            // dummy u8
            Self::Int => PyInt::<R>::from(RsInt::U8).fmt(f),
            // dummy f32
            Self::Float => PyFloat::<R>::from(RsFloat::F32).fmt(f),
            Self::Decimal => PyDecimal::<R>::default().fmt(f),
            Self::Datetime => PyDatetime::<R>::default().fmt(f),
            Self::Date => PyDate::<R>::default().fmt(f),
            Self::Time => PyTime::<R>::default().fmt(f),
            Self::None => f.write_str("None"),
            Self::Dict(k, v) => write!(f, ":py:class:`dict`\\ [{k}, {v}]"),
            Self::Tuple(xs) => {
                let s = if xs.is_empty() {
                    "()".into()
                } else {
                    xs.iter().join(", ")
                };
                write!(f, ":py:class:`tuple`\\ [{s}]")
            }
            Self::List(x) => write!(f, ":py:class:`list`\\ [{x}]"),
            Self::StrLiteral(x) => x.fmt(f),
            Self::IntLiteral(x) => x.fmt(f),
            Self::PyClass(x) => x.fmt(f),
            Self::PyAlias(x) => x.fmt(f),
            Self::Union(x0, x1, xs) => {
                let s = [&*(*x0), &*(*x1)].into_iter().chain(xs.iter()).join(" | ");
                write!(f, "{s}")
            }
        }
    }
}

macro_rules! impl_display_pycomplex {
    ($t:ident) => {
        impl<R: Clone + PartialEq + Eq + Hash> fmt::Display for $t<R> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
                write!(f, "{}", self.as_atom().flatten_unions())
            }
        }
    };
}

impl_display_pycomplex!(PyOpt);
impl_display_pycomplex!(PyUnion);
impl_display_pycomplex!(PyDict);
impl_display_pycomplex!(PyList);
impl_display_pycomplex!(PyTuple);

impl fmt::Display for PyStrLiteral {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        self.fmt_with(f, |s| format!("\"{s}\""))
    }
}

impl fmt::Display for PyIntLiteral {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        self.fmt_with(f, |s| format!("{s}"))
    }
}

impl<R> fmt::Display for PyClass<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let n = self.docpath.iter().chain(once(&self.pyname)).join(".");
        write!(f, ":py:class:`{n}`")
    }
}

impl<R: Clone + Eq + Hash> fmt::Display for PyAlias<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let generics = if self.generics.is_empty() {
            String::new()
        } else {
            format!("\\ [{}]", self.generics.iter().join(","))
        };
        let n = self.docpath.iter().chain(once(&self.pyname)).join(".");
        write!(f, ":py:class:`{n}`{generics}")
    }
}

macro_rules! impl_display_pytype {
    ($t:ident, $s:expr) => {
        impl<R> fmt::Display for $t<R> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
                write!(f, ":py:class:`{}`", $s)
            }
        }
    };
}

impl_display_pytype!(PyBool, "bool");
impl_display_pytype!(PyStr, "str");
impl_display_pytype!(PyBytes, "bytes");
impl_display_pytype!(PyInt, "int");
impl_display_pytype!(PyFloat, "float");
impl_display_pytype!(PyDecimal, "~decimal.Decimal");
impl_display_pytype!(PyDate, "~datetime.date");
impl_display_pytype!(PyTime, "~datetime.time");
impl_display_pytype!(PyDatetime, "~datetime.datetime");

impl fmt::Display for SegmentSrc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        let s = match self {
            Self::Header => HEADER,
            Self::Any => formatcp!("{HEADER} or {TEXT}"),
        };
        f.write_str(s)
    }
}

fn fmt_docstring_nonparam(s: &str) -> String {
    if s.starts_with('*') {
        // format bulleted lists with 2 space handing indent after first line
        fmt_hanging_indent(MAX_LINE_LEN, 2, s)
    } else {
        fmt_hanging_indent(MAX_LINE_LEN, 0, s)
    }
}

fn fmt_docstring_param(s: &str) -> String {
    fmt_hanging_indent(MAX_LINE_LEN, 4, s)
}

fn fmt_hanging_indent(width: usize, indent: usize, s: &str) -> String {
    let i = " ".repeat(indent);
    let xs = s.split_whitespace().filter(|x| !x.is_empty());
    let mut is_first = true;
    let mut line_len = 0_usize;
    let mut tmp = vec![]; // buffer for current line
    let mut zs = vec![]; // buffer for indented lines
    for x in xs {
        // add length of word (without next space)
        line_len = line_len.checked_add(x.len()).unwrap();
        // If length exceeds target width, reset length, join line buffer with
        // spaces, collect line in final line buffer, then make new line buffer
        // and initialize with a hanging indent. This will only happen if we hit
        // the target length at least once so the first line will never have a
        // hanging indent.
        //
        // Otherwise, add 1 to length to account for space after word.
        //
        // In all cases, add the next word to the line buffer, which may only
        // have a leading indent if it was reset immediately before.
        if line_len > width {
            let new = tmp.iter().join(" ");
            let new_indent = if is_first { new } else { format!("{i}{new}") };
            zs.push(new_indent);
            line_len = x.len().checked_add(indent).unwrap();
            is_first = false;
            tmp.clear();
        } else {
            line_len = line_len.checked_add(1).unwrap();
        }
        tmp.push(x);
    }
    let new = tmp.iter().join(" ");
    let new_indent = if is_first { new } else { format!("{i}{new}") };
    zs.push(new_indent);
    zs.iter().join("\n")
}

fn fmt_comma_sep_list<X: fmt::Display>(xs: &[X], conj: &str) -> String {
    let n = xs.len();
    match n.cmp(&2) {
        Ordering::Less => xs.iter().join(""),
        Ordering::Equal => xs.iter().join(&format!(" {conj} ")),
        Ordering::Greater => {
            let mut it = xs.iter();
            let x0 = it.by_ref().take(n.checked_sub(1).unwrap()).join(", ");
            let c = format!(", {conj} ");
            once(x0).chain(it.map(ToString::to_string)).join(&c)
        }
    }
}

fn unwrap_type_as_path(ty: &Type) -> &Path {
    if let Type::Path(p) = ty {
        &p.path
    } else {
        panic!("not a path")
    }
}

fn unwrap_generic<'a>(name: &str, ty: &'a Path) -> (&'a Path, bool) {
    if let Some(segment) = ty.segments.last()
        && segment.ident == name
        && let PathArguments::AngleBracketed(args) = &segment.arguments
        && let Some(GenericArgument::Type(Type::Path(inner_type))) = args.args.first()
    {
        return (&inner_type.path, true);
    }
    (ty, false)
}

fn split_ident_version(name: &Ident) -> (String, Version) {
    let n = name.to_string();
    let (ret, v) = n.split_at(n.len().checked_sub(3).unwrap());
    let version = Version::from_short_underscore(v).expect("version should be like 'X_Y'");
    (ret.into(), version)
}

fn split_ident_version_checked(which: &'static str, name: &Ident) -> Version {
    let (n, v) = split_ident_version(name);
    assert!(
        n.as_str() == which,
        "identifier should be like '{which}X_Y'"
    );
    v
}

fn split_ident_version_pycore(name: &Ident) -> (bool, Version) {
    let (base, version) = split_ident_version(name);
    assert!(
        base == "PyCoreTEXT" || base == "PyCoreDataset",
        "must be PyCore(TEXT|Dataset)X_Y"
    );
    (base == "PyCoreDataset", version)
}

fn path_strip_args(mut path: Path) -> Path {
    for segment in &mut path.segments {
        segment.arguments = PathArguments::None;
    }
    path
}

fn element_path(version: Version) -> Path {
    let otype = pyoptical(version);
    let ttype = pytemporal(version);
    let element_path = quote!(fireflow_core::text::named_vec::Element);
    parse_quote!(#element_path<#ttype, #otype>)
}

fn keyword_path(n: &str) -> Path {
    let t = format_ident!("{n}");
    parse_quote!(fireflow_core::text::keywords::#t)
}

fn config_path(n: &str) -> Path {
    let t = format_ident!("{n}");
    parse_quote!(fireflow_core::config::#t)
}

fn types_config_path(n: &str) -> Path {
    let t = format_ident!("{n}");
    parse_quote!(fireflow_types::config::#t)
}

fn pyoptical(version: Version) -> Ident {
    format_ident!("PyOptical{}", version.short_underscore())
}

fn pytemporal(version: Version) -> Ident {
    format_ident!("PyTemporal{}", version.short_underscore())
}

fn make_data_schema_datatype(pyname: &Ident, dt: &str) -> TokenStream2 {
    let d = format!("The value of {DATATYPE}.");
    let doc = DocString::new_ivar(d, PyAlias::new_datatype())
        .paras([format!("Will always return {dt}.", dt = code_str(dt))]);
    doc.into_impl_get(pyname, "datatype", |_, _| quote!(self.0.datatype().into()))
}

fn make_data_schema_is_float(pyname: &Ident, is_float: bool) -> TokenStream2 {
    let s = if is_float { TRUE } else { FALSE };
    let d = "Denotes of numeric type is floating point.";
    let doc = DocString::new_ivar(d, PyBool::default()).paras([format!("Will always return {s}.")]);
    doc.into_impl_get(pyname, "is_float", |_, _| quote!(#is_float))
}

fn make_byte_width(pyname: &Ident, nbytes: usize) -> TokenStream2 {
    let s0 = format!("Will always return {}.", code(nbytes));
    let s1 = format!(
        "This corresponds to the value of {PNB} divided by 8, which are \
         all equal for this data schema.",
    );
    let doc = DocString::new_ivar(
        "The width of each measurement in bytes.",
        PyAlias::new_py(["typing"], "ByteWidth").rstype(parse_quote!(usize)),
    )
    .paras([s0, s1]);

    doc.into_impl_get(pyname, "byte_width", |_, _| quote!(#nbytes))
}

impl Version {
    #[must_use]
    fn short(self) -> &'static str {
        match self {
            Self::FCS2_0 => "2.0",
            Self::FCS3_0 => "3.0",
            Self::FCS3_1 => "3.1",
            Self::FCS3_2 => "3.2",
        }
    }

    #[must_use]
    fn short_underscore(self) -> &'static str {
        match self {
            Self::FCS2_0 => "2_0",
            Self::FCS3_0 => "3_0",
            Self::FCS3_1 => "3_1",
            Self::FCS3_2 => "3_2",
        }
    }

    // #[must_use]
    // pub fn from_short(s: &str) -> Option<Self> {
    //     match s {
    //         "2.0" => Some(Self::FCS2_0),
    //         "3.0" => Some(Self::FCS3_0),
    //         "3.1" => Some(Self::FCS3_1),
    //         "3.2" => Some(Self::FCS3_2),
    //         _ => None,
    //     }
    // }

    #[must_use]
    fn from_short_underscore(s: &str) -> Option<Self> {
        match s {
            "2_0" => Some(Self::FCS2_0),
            "3_0" => Some(Self::FCS3_0),
            "3_1" => Some(Self::FCS3_1),
            "3_2" => Some(Self::FCS3_2),
            _ => None,
        }
    }
}

impl AnySegment {
    fn name(self) -> &'static str {
        match self {
            Self::PrimaryTEXT => formatcp!("Primary {TEXT}"),
            Self::SuppTEXT => formatcp!("Supplemental {TEXT}"),
            Self::Data => DATA,
            Self::Analysis => ANALYSIS,
            Self::Other => OTHER,
        }
    }

    fn id(self) -> Ident {
        let id = match self {
            Self::PrimaryTEXT => "PrimaryTextSegmentId",
            Self::SuppTEXT => "SupplementalTextSegmentId",
            Self::Data => "DataSegmentId",
            Self::Analysis => "AnalysisSegmentId",
            Self::Other => "OtherSegmentId",
        };
        format_ident!("{id}")
    }

    fn correction_path(self, is_header: bool) -> Path {
        let src = if is_header {
            "OffsetsFromHeader"
        } else {
            "OffsetsFromTEXT"
        };
        let s = format_ident!("{src}");
        let i = self.id();
        let root = quote!(fireflow_types::segment);
        // TODO non-obvious '::' in path before the parameters
        parse_quote! (#root::OffsetsCorrection::<#root::#i, #root::#s>)
    }
}

impl Kw {
    fn fun_name(self) -> String {
        self.base_name().as_str().to_lowercase().replace('$', "")
    }

    fn kw(self) -> String {
        fcs_kw(self.base_name())
    }

    fn type_name(self) -> Path {
        let n = match self {
            Self::Mode => "Mode",
            Self::Mode3_2 => "Mode3_2",
            Self::Cyt => "Cyt",
            Self::Cyt3_2 => "Cyt3_2",
            Self::Abrt => "Abrt",
            Self::Com => "Com",
            Self::Cells => "Cells",
            Self::Exp => "Exp",
            Self::Fil => "Fil",
            Self::Inst => "Inst",
            Self::Lost => "Lost",
            Self::Op => "Op",
            Self::Proj => "Proj",
            Self::Smno => "Smno",
            Self::Src => "Src",
            Self::Sys => "Sys",
            Self::Cytsn => "Cytsn",
            Self::Unicode => "Unicode",
            Self::CSVBits => "CSVBits",
            Self::CSTot => "CSTot",
            Self::LastModifier => "LastModifier",
            Self::LastModified => "LastModified",
            Self::Originality => "Originality",
            Self::Plateid => "Plateid",
            Self::Platename => "Platename",
            Self::Wellid => "Wellid",
            Self::Vol => "Vol",
            Self::Flowrate => "Flowrate",
            Self::Carrierid => "Carrierid",
            Self::Carriertype => "Carriertype",
            Self::Locationid => "Locationid",
            Self::UnstainedInfo => "UnstainedInfo",
            Self::Spillover => return parse_quote!(fireflow_core::text::spillover::NESpillover),
            Self::UnstainedCenters => "UnstainedCenters",
            Self::Tr => "Trigger",
        };
        keyword_path(n)
    }

    const fn base_name(self) -> &'static NEStr {
        match self {
            Self::Mode | Self::Mode3_2 => sk::MODE,
            Self::Cyt | Self::Cyt3_2 => sk::CYT,
            Self::Abrt => sk::ABRT,
            Self::Com => sk::COM,
            Self::Cells => sk::CELLS,
            Self::Exp => sk::EXP,
            Self::Fil => sk::FIL,
            Self::Inst => sk::INST,
            Self::Lost => sk::LOST,
            Self::Op => sk::OP,
            Self::Proj => sk::PROJ,
            Self::Smno => sk::SMNO,
            Self::Src => sk::SRC,
            Self::Sys => sk::SYS,
            Self::Cytsn => sk::CYTSN,
            Self::Unicode => sk::UNICODE,
            Self::CSVBits => sk::CSVBITS,
            Self::CSTot => sk::CSTOT,
            Self::LastModifier => sk::LAST_MODIFIER,
            Self::LastModified => sk::LAST_MODIFIED,
            Self::Originality => sk::ORIGINALITY,
            Self::Plateid => sk::PLATEID,
            Self::Platename => sk::PLATENAME,
            Self::Wellid => sk::WELLID,
            Self::Vol => sk::VOL,
            Self::Flowrate => sk::FLOWRATE,
            Self::Carrierid => sk::CARRIERID,
            Self::Carriertype => sk::CARRIERTYPE,
            Self::Locationid => sk::LOCATIONID,
            Self::UnstainedInfo => sk::UNSTAINEDINFO,
            Self::Spillover => sk::SPILLOVER,
            Self::UnstainedCenters => sk::UNSTAINEDCENTERS,
            Self::Tr => sk::TR,
        }
    }

    fn as_pytype<E>(self) -> PyType<E>
    where
        E: From<PyException>,
    {
        let path = self.type_name();
        match self {
            Self::Mode => PyAlias::new_py(["typing"], "Mode").rstype(path).into(),
            Self::Mode3_2 => {
                PyOpt::new1(PyAlias::new_py(["typing"], "Mode3_2").rstype(path)).into()
            }
            Self::Cyt
            | Self::Com
            | Self::Cells
            | Self::Exp
            | Self::Fil
            | Self::Inst
            | Self::Op
            | Self::Proj
            | Self::Smno
            | Self::Src
            | Self::Sys
            | Self::Cytsn
            | Self::LastModifier
            | Self::Plateid
            | Self::Platename
            | Self::Wellid
            | Self::Flowrate
            | Self::Carrierid
            | Self::Carriertype
            | Self::Locationid
            | Self::UnstainedInfo => PyStr::default().rstype(path).into(),
            Self::Cyt3_2 => PyStr::new_ne_str_inner(path).into(),
            Self::Abrt | Self::Lost => PyOpt::new1(PyInt::new_u32().rstype(path)).into(),
            Self::CSVBits | Self::CSTot => PyInt::new_u32().rstype(path).into(),
            Self::Unicode => {
                let inner = PyAlias::new_py(["typing"], "Unicode").rstype(path);
                PyOpt::new1(inner).into()
            }
            Self::LastModified => PyOpt::new1(PyDatetime::default().rstype(path)).into(),
            Self::Originality => {
                let inner = PyAlias::new_py(["typing"], "Originality").rstype(path);
                PyOpt::new1(inner).into()
            }
            Self::Vol => PyOpt::new1(PyFloat::new_non_negative_float().rstype(path)).into(),
            Self::Spillover => {
                let inner = PyAlias::new_py(["typing"], "Spillover").rstype(path);
                PyOpt::new1(inner).into()
            }
            Self::UnstainedCenters => PyAlias::new_py(["typing"], "UnstainedCenters")
                .rstype(path)
                .set_default(PyDict::new_dummy())
                .into(),
            Self::Tr => {
                let inner = PyAlias::new_py(["typing"], "Trigger").rstype(path);
                PyOpt::new1(inner).into()
            }
        }
    }
}

impl MeasKw {
    fn type_name(self) -> Path {
        let n = match self {
            Self::PnS => "Longname",
            Self::PnF => "Filter",
            Self::PnL2_0 => "Wavelength",
            Self::PnL3_1 => "Wavelengths",
            Self::PnO => "Power",
            Self::PnT => "DetectorType",
            Self::PnP => "PercentEmitted",
            Self::PnV => "DetectorVoltage",
            Self::PnCALIBRATION3_1 => "Calibration3_1",
            Self::PnCALIBRATION3_2 => "Calibration3_2",
            Self::PnD => "Display",
            Self::PnDET => "DetectorName",
            Self::PnTAG => "Tag",
            Self::PnTYPETemporal => "TemporalType",
            Self::PnTYPEOptical => "OpticalType",
            Self::PnFEATURE => "Feature",
            Self::PnANALYTE => "Analyte",
            Self::PKn => "PeakIndex",
            Self::PKNn => "PeakCount",
        };
        keyword_path(n)
    }

    const fn fun_singular_name(self) -> &'static str {
        match self {
            // Self::PnETemporal => "has_scale",
            Self::PnS => "longname",
            Self::PnF => "filter",
            Self::PnL2_0 => "wavelength",
            Self::PnL3_1 => "wavelengths",
            Self::PnO => "power",
            Self::PnT => "detector_type",
            Self::PnP => "percent_emitted",
            Self::PnV => "detector_voltage",
            Self::PnCALIBRATION3_1 | Self::PnCALIBRATION3_2 => "calibration",
            Self::PnD => "display",
            Self::PnDET => "detector_name",
            Self::PnTAG => "tag",
            Self::PnTYPETemporal => "has_type",
            Self::PnTYPEOptical => "measurement_type",
            Self::PnFEATURE => "feature",
            Self::PnANALYTE => "analyte",
            Self::PKn => "peak_index",
            Self::PKNn => "peak_count",
        }
    }

    const fn kw(self) -> &'static str {
        match self {
            // Self::PnETemporal => PNE,
            Self::PnS => fcs_kw!(sk::PNS.as_str()),
            Self::PnF => fcs_kw!(sk::PNF.as_str()),
            Self::PnL2_0 | Self::PnL3_1 => fcs_kw!(sk::PNL.as_str()),
            Self::PnO => fcs_kw!(sk::PNO.as_str()),
            Self::PnT => fcs_kw!(sk::PNT.as_str()),
            Self::PnP => fcs_kw!(sk::PNP.as_str()),
            Self::PnV => fcs_kw!(sk::PNV.as_str()),
            Self::PnCALIBRATION3_1 | Self::PnCALIBRATION3_2 => fcs_kw!(sk::PNCALIBRATION.as_str()),
            Self::PnD => fcs_kw!(sk::PND.as_str()),
            Self::PnDET => fcs_kw!(sk::PNDET.as_str()),
            Self::PnTAG => fcs_kw!(sk::PNTAG.as_str()),
            Self::PnTYPETemporal | Self::PnTYPEOptical => PNTYPE,
            Self::PnFEATURE => PNFEATURE,
            Self::PnANALYTE => fcs_kw!(sk::PNANALYTE.as_str()),
            Self::PKn => fcs_kw!(sk::PKN.as_str()),
            Self::PKNn => fcs_kw!(sk::PKNN.as_str()),
        }
    }

    const fn fun_plural_name(self) -> &'static str {
        match self {
            Self::PnS => "longnames",
            Self::PnF => "filters",
            Self::PnL2_0 | Self::PnL3_1 => "wavelengths",
            Self::PnO => "powers",
            Self::PnT => "detector_types",
            Self::PnP => "percents_emitted",
            Self::PnV => "detector_voltages",
            Self::PnCALIBRATION3_1 | Self::PnCALIBRATION3_2 => "calibrations",
            Self::PnD => "displays",
            Self::PnDET => "detector_names",
            Self::PnTAG => "tags",
            Self::PnFEATURE => "features",
            Self::PnANALYTE => "analytes",
            Self::PKn => "peak_indices",
            Self::PKNn => "peak_counts",
            _ => panic!("plural names should not be used for this"),
        }
    }

    fn as_pytype<E>(self) -> PyType<E>
    where
        E: From<PyException>,
    {
        let path = self.type_name();
        let pf = PyFloat::new_positive_float();
        match self {
            // Self::PnETemporal |
            Self::PnTYPETemporal => PyBool::default().rstype(path).into(),
            Self::PnS
            | Self::PnF
            | Self::PnT
            | Self::PnDET
            | Self::PnTAG
            | Self::PnANALYTE
            | Self::PnTYPEOptical => PyStr::default().rstype(path).into(),
            Self::PnFEATURE => PyOpt::new1(PyStr::default().rstype(path)).into(),
            Self::PnL2_0 => PyOpt::new1(pf.rstype(path)).into(),
            Self::PnL3_1 => PyList::new(pf, path, None).into(),
            Self::PnO | Self::PnP | Self::PnV => {
                PyOpt::new1(PyFloat::new_non_negative_float().rstype(path)).into()
            }
            Self::PnCALIBRATION3_1 => {
                let inner = PyAlias::new_py(["typing"], "Calibration3_1").rstype(path);
                PyOpt::new1(inner).into()
            }
            Self::PnCALIBRATION3_2 => {
                let inner = PyAlias::new_py(["typing"], "Calibration3_2").rstype(path);
                PyOpt::new1(inner).into()
            }
            Self::PnD => {
                let desc = format!(
                    "if {ARG_TOKEN} represents a log display (field 1 is \
                     {TRUE}) and the two floats are not both positive"
                );
                let exc = PyException::new_value().desc(desc);
                let inner = PyAlias::new_py(["typing"], "Display");
                PyOpt::new1(inner.exc(exc).rstype(path)).into()
            }
            Self::PKn | Self::PKNn => PyOpt::new1(PyInt::new_u32().rstype(path)).into(),
        }
    }

    fn optical_only(self) -> bool {
        !matches!(self, Self::PnS | Self::PnD | Self::PKn | Self::PKNn)
    }
}

fn property_stub_str<E>(pytype: &PyType<E>, name: impl fmt::Display) -> Vec<String>
where
    E: Clone + PartialEq + Eq + Hash,
{
    let prop = "@property";
    let def = format!("def {name}(self) -> {}: ...", pytype.stub_type());
    vec![prop.into(), def]
}

fn function_stub_str(
    returns: Option<&DocReturn<PyType<()>>>,
    selfarg: Option<&'static str>,
    args: &[DocArgParam],
    name: impl fmt::Display,
) -> String {
    let arg_stubs = selfarg
        .map(Into::into)
        .into_iter()
        .chain(args.iter().map(DocArgParam::arg_stub))
        .join(",");
    let ret = returns.map_or("None".into(), DocReturn::stub_type);
    format!("def {name}({arg_stubs}) -> {ret}: ...")
}

fn decl_function_stub_data(stubname: &Ident, stub: &String, name: &String) -> TokenStream2 {
    if cfg!(feature = "stub") {
        quote! {
            #[distributed_slice(STUBS)]
            static #stubname: StubData = StubData::new(#stub, StubType::Function(#name));
        }
    } else {
        quote!()
    }
}

fn decl_class_stub_data(stubname: &Ident, stub: &String, id: &String) -> TokenStream2 {
    if cfg!(feature = "stub") {
        quote! {
            #[distributed_slice(STUBS)]
            static #stubname: StubData = StubData::new(#stub, StubType::Class(#id));
        }
    } else {
        quote!()
    }
}

fn decl_classmethod_stub_data(stubname: &Ident, stub: &String, parentid: &String) -> TokenStream2 {
    if cfg!(feature = "stub") {
        quote! {
            #[distributed_slice(STUBS)]
            static #stubname: StubData = StubData::new(#stub, StubType::Classmethod(#parentid));
        }
    } else {
        quote!()
    }
}

fn decl_method_stub_data(stubname: &Ident, stub: &String, parentid: &String) -> TokenStream2 {
    if cfg!(feature = "stub") {
        quote! {
            #[distributed_slice(STUBS)]
            static #stubname: StubData = StubData::new(#stub, StubType::Method(#parentid));
        }
    } else {
        quote!()
    }
}

fn decl_attr_stub_data(stubname: &Ident, stub: &String, parentid: &String) -> TokenStream2 {
    if cfg!(feature = "stub") {
        quote! {
            #[distributed_slice(STUBS)]
            static #stubname: StubData = StubData::new(#stub, StubType::Attr(#parentid));
        }
    } else {
        quote!()
    }
}

fn decl_propery_stub_data(stubname: &Ident, stub: &String, parentid: &String) -> TokenStream2 {
    if cfg!(feature = "stub") {
        quote! {
            #[distributed_slice(STUBS)]
            static #stubname: StubData = StubData::new(#stub, StubType::Prop(#parentid));
        }
    } else {
        quote!()
    }
}

fn decl_pydantic_fields(confname: &str, params: &[DocArgParam]) -> TokenStream2 {
    let name = format_ident!("{}_FIELDS", confname.to_uppercase());
    let fields: Vec<_> = params.iter().map(DocArg::as_pydantic_field).collect();
    let n = params.len();
    if cfg!(feature = "stub") {
        quote! {
            pub const #name: [&'static str; #n] = [#(#fields),*];
        }
    } else {
        quote!()
    }
}

const MAX_LINE_LEN: usize = 72;

const ALL_VERSIONS: [Version; 4] = [
    Version::FCS2_0,
    Version::FCS3_0,
    Version::FCS3_1,
    Version::FCS3_2,
];

/// String to replace with argument name in exceptions attached to arguments.
const ARG_TOKEN: &str = "%x";

// formatted links used in many places

const CHRONO_REF: &str =
    "`chrono <https://docs.rs/chrono/latest/chrono/format/strftime/index.html>`__";

const REGEXP_REF: &str = "`regexp-syntax <https://docs.rs/regex/latest/regex/#syntax>`__";

// formatted python constants used all over the place

const PYREFLOW: &str = code!("pyreflow");
const TRUE: &str = code!("True");
const FALSE: &str = code!("False");
const NONE: &str = code!("None");
const UNIT: &str = code!("()");
const NAN: &str = code!("NaN");
const INF: &str = code!("inf");
const NEG_INF: &str = code!("-inf");
const DOLLAR_STR: &str = code_str!("$");
const FEATURE_AREA_STR: &str = code_str!(tk::OPT_FEATURE_AREA.as_str());
const FEATURE_WIDTH_STR: &str = code_str!(tk::OPT_FEATURE_WIDTH.as_str());
const FEATURE_HEIGHT_STR: &str = code_str!(tk::OPT_FEATURE_HEIGHT.as_str());
const BYTEORD_LITTLE_STR: &str = code_str!(tk::BYTEORD_LITTLE.as_str());
const BYTEORD_BIG_STR: &str = code_str!(tk::BYTEORD_BIG.as_str());

// argument names that are referenced in doc strings

const MEASUREMENTS: &str = "measurements";
const UINT_RANGES: &str = "ranges";

// formatted segment names

const HEADER: &str = fcs_seg!("HEADER");
const TEXT: &str = fcs_seg!("TEXT");
const DATA: &str = fcs_seg!("DATA");
const ANALYSIS: &str = fcs_seg!("ANALYSIS");
const OTHER: &str = fcs_seg!("OTHER");

// formatted keywords

const PN_ANY: &str = fcs_kw!("$Pn\\*");
const GM_ANY: &str = fcs_kw!("$Gm\\*");
const RN_ANY: &str = fcs_kw!("$Rn\\*");

const NEXTDATA: &str = fcs_kw!(sk::NEXTDATA.as_str());
const DATATYPE: &str = fcs_kw!(sk::DATATYPE.as_str());
const BYTEORD: &str = fcs_kw!(sk::BYTEORD.as_str());
const TOT: &str = fcs_kw!(sk::TOT.as_str());
const TIMESTEP: &str = fcs_kw!(sk::TIMESTEP.as_str());
const DATE: &str = fcs_kw!(sk::DATE.as_str());
const BTIM: &str = fcs_kw!(sk::BTIM.as_str());
const ETIM: &str = fcs_kw!(sk::ETIM.as_str());
const BEGINDATETIME: &str = fcs_kw!(sk::BEGINDATETIME.as_str());
const ENDDATETIME: &str = fcs_kw!(sk::ENDDATETIME.as_str());
const PAR: &str = fcs_kw!(sk::PAR.as_str());
const GATE: &str = fcs_kw!(sk::GATE.as_str());
const GATING: &str = fcs_kw!(sk::GATING.as_str());
const PNR: &str = fcs_kw!(sk::PNR.as_str());
const PNB: &str = fcs_kw!(sk::PNB.as_str());
const PNN: &str = fcs_kw!(sk::PNN.as_str());
const PNE: &str = fcs_kw!(sk::PNE.as_str());
const GME: &str = fcs_kw!(sk::GME.as_str());
const PNG: &str = fcs_kw!(sk::PNG.as_str());
const PNDATATYPE: &str = fcs_kw!(sk::PNDATATYPE.as_str());
const PNFEATURE: &str = fcs_kw!(sk::PNFEATURE.as_str());
const PNTYPE: &str = fcs_kw!(sk::PNTYPE.as_str());

// misc

const TIMEPATTERN_NAME3_0: &str = "1/60 seconds";
const TIMEPATTERN_NAME3_1: &str = "centiseconds";
