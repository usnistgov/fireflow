use std::env::args;

fn main() {
    let cmd = args().nth(1).expect("missing command argument");

    let stubs = include_str!(concat!(env!("OUT_DIR"), "/_pyreflow.pyi"));
    let pydantic = include_str!(concat!(env!("OUT_DIR"), "/pydantic.py"));

    match cmd.as_str() {
        "stub" => print!("{stubs}"),
        "pydantic" => print!("{pydantic}"),
        _ => panic!("unknown command {cmd}"),
    }
}
