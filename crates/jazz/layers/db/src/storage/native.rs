//! Rusqlite connection, prepared statements and borrowed rows.
use super::*;

impl From<StatementStatus> for rusqlite::StatementStatus {
    fn from(status: StatementStatus) -> Self {
        match status {
            StatementStatus::FullscanStep => Self::FullscanStep,
            StatementStatus::Sort => Self::Sort,
            StatementStatus::VmStep => Self::VmStep,
            StatementStatus::RePrepare => Self::RePrepare,
        }
    }
}

fn bind_native<I: IntoIterator>(statement: &mut rusqlite::Statement<'_>, values: I) -> SqlResult<()>
where
    I::Item: ToSql,
{
    let mut n = 0;
    for value in values {
        n += 1;
        statement.raw_bind_parameter(n, value.as_cell())?;
    }
    if n != statement.parameter_count() {
        return Err(SqlError::InvalidParameterCount(
            n,
            statement.parameter_count(),
        ));
    }
    Ok(())
}

pub enum NativeStatement<'a> {
    Cached(rusqlite::CachedStatement<'a>),
    Uncached(rusqlite::Statement<'a>),
}

impl<'a> NativeStatement<'a> {
    fn statement(&mut self) -> &mut rusqlite::Statement<'a> {
        match self {
            Self::Cached(stmt) => stmt,
            Self::Uncached(stmt) => stmt,
        }
    }
}

impl SqlConnection for rusqlite::Connection {
    type Stmt<'a> = NativeStatement<'a>;
    type Rows<'a> = rusqlite::Rows<'a>;
    type Row<'a> = &'a rusqlite::Row<'a>;

    fn prepare(&self, sql: &str, cache: bool) -> SqlResult<Statement<'_, Self>> {
        let prepare = || -> SqlResult<NativeStatement<'_>> {
            Ok(if cache {
                NativeStatement::Cached(self.prepare_cached(sql)?)
            } else {
                NativeStatement::Uncached(self.prepare(sql)?)
            })
        };
        #[cfg(all(feature = "read-pool", not(target_arch = "wasm32")))]
        let prepared = crate::db::read_pool::note_prepare(self, sql, cache, prepare)?;
        #[cfg(not(all(feature = "read-pool", not(target_arch = "wasm32"))))]
        let prepared = prepare()?;
        Ok(Statement::new(prepared))
    }

    fn bind(stmt: &mut Self::Stmt<'_>, values: impl IntoIterator<Item: ToSql>) -> SqlResult<()> {
        bind_native(stmt.statement(), values)
    }

    fn column_count(row: &Self::Row<'_>) -> usize {
        row.as_ref().column_count()
    }
    async fn execute(stmt: &mut Self::Stmt<'_>) -> SqlResult<usize> {
        Ok(stmt.statement().raw_execute()?)
    }
    fn reset_status(stmt: &Self::Stmt<'_>, status: StatementStatus) -> i32 {
        match stmt {
            NativeStatement::Cached(s) => s.reset_status(status.into()),
            NativeStatement::Uncached(s) => s.reset_status(status.into()),
        }
    }
    async fn query<'a>(stmt: &'a mut Self::Stmt<'_>) -> SqlResult<Self::Rows<'a>> {
        Ok(stmt.statement().raw_query())
    }

    #[inline]
    async fn next<'a>(rows: &'a mut Self::Rows<'_>) -> SqlResult<Option<Self::Row<'a>>> {
        Ok(rows.next()?)
    }

    #[inline]
    fn cell<'a>(row: &'a Self::Row<'_>, index: usize) -> SqlResult<Cell<'a>> {
        Ok(row.get_ref(index)?.into())
    }

    fn column_name<'a>(row: &'a Self::Row<'_>, index: usize) -> SqlResult<&'a str> {
        Ok(row.as_ref().column_name(index)?)
    }
    fn shared_reader(&self) -> Option<Self> {
        None
    }
    fn is_read_only(&self) -> bool {
        rusqlite::Connection::is_readonly(self, rusqlite::MAIN_DB).unwrap_or(false)
    }
    fn configure_for_db(&self) -> SqlResult<()> {
        // Statements are keyed per table and verb. The default 16 entries
        // thrash as soon as a schema has a few tables.
        self.set_prepared_statement_cache_capacity(512);
        // Rebinding LIMIT would otherwise expire the cached read and replan it.
        self.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_ENABLE_QPSG,
            true,
        )?;
        #[cfg(feature = "durable-object-limits")]
        crate::durable_object_limits::apply(self);
        #[cfg(feature = "sql-trace")]
        crate::sql_trace::install(self);
        Ok(())
    }

    fn begin_savepoint(&self, name: &str) -> Result<(), Error> {
        self.execute_batch(&format!("SAVEPOINT {name}"))
            .map_err(crate::values::storage)
    }

    fn end_savepoint(&self, name: &str, keep: bool) -> Result<(), Error> {
        let sql = if keep {
            format!("RELEASE {name}")
        } else {
            format!("ROLLBACK TO {name}; RELEASE {name}")
        };
        let ended = match self.execute_batch(&sql) {
            // SQLite can roll back the entire transaction on an error.
            Err(_) if !keep && self.is_autocommit() => Ok(()),
            result => result.map_err(crate::values::storage),
        };
        #[cfg(all(feature = "read-pool", not(target_arch = "wasm32")))]
        crate::db::read_pool::note_transaction_end(self);
        ended
    }

    async fn transaction(
        &self,
        name: &str,
        _bind_root: bool,
        body: impl AsyncFnOnce(Option<Self>) -> bool,
    ) -> Result<(), Error> {
        self.begin_savepoint(name)?;
        struct NativeScope<'a> {
            conn: &'a rusqlite::Connection,
            name: &'a str,
            open: bool,
        }
        impl Drop for NativeScope<'_> {
            fn drop(&mut self) {
                if self.open {
                    let _ = self.conn.end_savepoint(self.name, false);
                }
            }
        }
        let mut scope = NativeScope {
            conn: self,
            name,
            open: true,
        };
        let keep = body(None).await;
        self.end_savepoint(name, keep)?;
        scope.open = false;
        Ok(())
    }
    async fn execute_batch(&self, sql: &str) -> SqlResult<()> {
        Ok(rusqlite::Connection::execute_batch(self, sql)?)
    }
    async fn execute_schema_script(&self, sql: &str) -> SqlResult<()> {
        for_each_statement(sql, |statement| Ok(self.execute_batch(statement)?))
    }
    fn is_autocommit(&self) -> bool {
        self.is_autocommit()
    }

    async fn last_insert_rowid(&self) -> SqlResult<i64> {
        Ok(self.last_insert_rowid())
    }

    async fn total_changes(&self) -> SqlResult<u64> {
        Ok(self.total_changes())
    }

    fn max_parameters(&self) -> SqlResult<usize> {
        self.limit(rusqlite::limits::Limit::SQLITE_LIMIT_VARIABLE_NUMBER)
            .map(|n| n as usize)
            .map_err(Into::into)
    }

    fn commit_hook(&self, hook: Option<Box<dyn FnMut() -> bool + Send>>) -> SqlResult<()> {
        self.commit_hook(hook).map_err(Into::into)
    }

    fn rollback_hook(&self, hook: Option<Box<dyn FnMut() + Send>>) -> SqlResult<()> {
        self.rollback_hook(hook).map_err(Into::into)
    }
}

// Keep each prepare within SQLite's statement length limit even for a large schema.
pub(super) fn for_each_statement(
    script: &str,
    mut run: impl FnMut(&str) -> SqlResult<()>,
) -> SqlResult<()> {
    let mut start = 0;
    for (end, _) in script.match_indices(';') {
        let statement = &script[start..=end];
        let text = std::ffi::CString::new(statement).map_err(|_| rusqlite::Error::InvalidQuery)?;
        // SAFETY: SQLite only reads this NUL-terminated string. A semicolon inside
        // a trigger body or a literal does not complete the statement.
        if unsafe { rusqlite::ffi::sqlite3_complete(text.as_ptr()) } != 0 {
            run(statement)?;
            start = end + 1;
        }
    }
    let rest = &script[start..];
    if !rest.trim().is_empty() {
        run(rest)?;
    }
    Ok(())
}
