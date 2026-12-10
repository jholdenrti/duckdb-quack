#include "quack_exec.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/enums/identifier_case_mode.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parser.hpp"

#include "storage/quack_catalog.hpp"
#include "storage/quack_transaction.hpp"

namespace duckdb {

// Why a scalar function and not quack_query_by_name: a table function has to report its result columns while
// the statement is being bound, and quack learns them by running the query on the server - so a write sent
// through quack_query_by_name happens at bind. PREPARE alone writes, and a statement DuckDB binds again at
// EXECUTE (now(), TIMESTAMPTZ, a changed catalog) writes twice. A scalar function's return type is fixed when
// it is registered, so binding needs nothing from the server, and DuckDB calls it only while executing: once
// per input row, so exactly once for SELECT quack_exec(...). It is VOLATILE, so no optimizer (constant folding,
// the remote pushdown's FoldExpression) evaluates it ahead of execution.
//
// The SQL runs verbatim on the server - INSERT ... ON CONFLICT, primary keys, sequences, anything the server's
// DuckDB accepts - on the connection of the caller's transaction (starting the remote transaction if needed),
// so it commits or rolls back with everything else that transaction does on the server.
//
// Returns the statement's row count (a single BIGINT result column with one row, which is what DML returns),
// otherwise NULL (DDL, queries). Rows a statement returns are drained and discarded: use quack_query_by_name to read.
//
// The call must be USED: DuckDB drops a projected column nothing reads, volatile or not, so
// "SELECT count(*) FROM (SELECT quack_exec(...))" never runs it. Select it directly.

//! Whether running "sql" can change the server's catalog, so our snapshot of it must be reloaded. Parsing is
//! local and cheap; anything that is not plain DML or a query counts as a catalog change.
static bool MayChangeCatalog(ClientContext &context, const string &sql) {
	Parser parser(context, IdentifierCaseMode::PRESERVE_CASE);
	try {
		parser.ParseQuery(sql);
	} catch (...) {
		// the server will report the error; assume the worst for the snapshot
		return true;
	}
	for (auto &statement : parser.statements) {
		switch (statement->type) {
		case StatementType::SELECT_STATEMENT:
		case StatementType::INSERT_STATEMENT:
		case StatementType::UPDATE_STATEMENT:
		case StatementType::DELETE_STATEMENT:
		case StatementType::MERGE_INTO_STATEMENT:
			continue;
		default:
			return true;
		}
	}
	return false;
}

static void QuackExecFunc(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto count = args.size();
	result.SetVectorType(VectorType::FLAT_VECTOR);
	for (idx_t row = 0; row < count; row++) {
		auto catalog_name = args.GetValue(0, row);
		auto sql = args.GetValue(1, row);
		if (catalog_name.IsNull() || sql.IsNull()) {
			throw InvalidInputException("quack_exec: catalog and sql cannot be NULL");
		}
		auto &catalog = QuackCatalog::GetQuackCatalog(context, catalog_name);
		auto sql_text = sql.GetValue<string>();
		auto &transaction = QuackTransaction::Get(context, catalog);
		auto collection = transaction.Query(sql_text);
		if (MayChangeCatalog(context, sql_text)) {
			catalog.Invalidate();
		}
		Value rows_changed(LogicalType::BIGINT);
		if (collection && collection->Types().size() == 1 && collection->Types()[0] == LogicalType::BIGINT &&
		    collection->Count() == 1) {
			rows_changed = collection->GetValue(0, 0);
		}
		result.SetValue(row, rows_changed);
	}
}

ScalarFunction QuackExecFunction::GetFunction() {
	ScalarFunction fun("quack_exec", {/* catalog */ LogicalType::VARCHAR, /* sql */ LogicalType::VARCHAR},
	                   LogicalType::BIGINT, QuackExecFunc);
	// never evaluated ahead of execution (constant folding, the remote pushdown's FoldExpression)
	fun.SetVolatile();
	// a NULL argument is an error, not a silent no-op
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	// it throws (server errors, bad arguments), so the optimizer must not move or speculatively evaluate it
	fun.SetFallible();
	return fun;
}

} // namespace duckdb
