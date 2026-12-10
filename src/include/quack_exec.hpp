#pragma once

namespace duckdb {

class ScalarFunction;

//! quack_exec(catalog, sql) -> BIGINT: run a SQL string on the server of an attached quack catalog, in the
//! caller's transaction, when the statement EXECUTES - never while it is being bound or prepared. Select it
//! directly: a call whose result nothing reads is pruned and never runs.
class QuackExecFunction {
public:
	static ScalarFunction GetFunction();
};

} // namespace duckdb
