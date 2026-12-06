use pyo3::prelude::*;

#[pyfunction]
fn core_version() -> &'static str {
    polars_lineage_core::VERSION
}

#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    module.add_function(wrap_pyfunction!(core_version, module)?)?;
    Ok(())
}
