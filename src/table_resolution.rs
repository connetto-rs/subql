use crate::backend::{PgVersion, Postgres};
use crate::{catalog_helpers, RegisterError, TableId};
use sql_traits::prelude::DatabaseLike;
use sql_traits::structs::TargetName;
use sqlparser::ast::{Ident, ObjectName};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableResolutionError {
    Ambiguous {
        qualified: String,
        unqualified: String,
        qualified_id: TableId,
        unqualified_id: TableId,
    },
    Unknown {
        qualified: Option<String>,
        unqualified: String,
    },
}

/// A table reference a parsed statement wrote, each part keeping the quoting
/// it was written with.
///
/// Rendering the parts back to text and reading that text again would lose
/// the quoting, so `"Reports"` would reach `reports`, and would read a dot
/// inside a quoted part as a qualifier.
pub struct SqlTableName<'a> {
    written: &'a ObjectName,
    name: &'a Ident,
    /// The qualifier, when the reference is a qualifier and a name. A longer
    /// reference names a catalog subql does not model, and resolves by its
    /// name alone.
    schema: Option<&'a Ident>,
}

impl<'a> SqlTableName<'a> {
    /// Read the parts of `written`.
    ///
    /// # Errors
    ///
    /// [`RegisterError::UnsupportedSql`] when a part is not an identifier.
    pub fn new(written: &'a ObjectName) -> Result<Self, RegisterError> {
        let missing = || RegisterError::UnsupportedSql("Missing table name".to_string());
        let mut name = None;
        let mut schema = None;
        for part in &written.0 {
            schema = name.replace(part.as_ident().ok_or_else(missing)?);
        }
        Ok(Self {
            written,
            name: name.ok_or_else(missing)?,
            schema: if written.0.len() == 2 { schema } else { None },
        })
    }

    /// Resolve the reference under the engine's comparison for written names.
    ///
    /// # Errors
    ///
    /// [`RegisterError::AmbiguousTable`] when the qualifier and the search path
    /// reach different tables, and [`RegisterError::UnknownTable`], naming the
    /// reference as written, when neither reaches one.
    pub fn resolve<V: PgVersion + 'static, DB: DatabaseLike>(
        &self,
        database: &DB,
    ) -> Result<TableId, RegisterError> {
        let name = crate::compiler::sql_shape::written_name_part(self.name);
        let qualified = self.schema.map(|schema| {
            name.clone()
                .with_schema(&schema.value, schema.quote_style.is_some())
        });
        resolve_table_reference::<V, DB>(qualified.as_ref(), &name, database).map_err(|error| {
            match error {
                TableResolutionError::Ambiguous {
                    qualified,
                    unqualified,
                    ..
                } => RegisterError::AmbiguousTable {
                    reference: qualified.clone(),
                    qualified,
                    unqualified,
                },
                TableResolutionError::Unknown { .. } => RegisterError::UnknownTable(self.written()),
            }
        })
    }

    /// The reference as the statement wrote it, quoting included.
    pub fn written(&self) -> String {
        self.written.to_string()
    }
}

/// Resolve a written reference through its qualifier, and through the search
/// path by its name alone, refusing one the two resolve differently.
pub fn resolve_table_reference<V: PgVersion + 'static, DB: DatabaseLike>(
    qualified: Option<&TargetName<'_>>,
    unqualified: &TargetName<'_>,
    database: &DB,
) -> Result<TableId, TableResolutionError> {
    let qualified_id = qualified.and_then(|target| {
        catalog_helpers::table_id_for_name::<Postgres<V>, DB>(database, target.clone())
    });
    let unqualified_id =
        catalog_helpers::table_id_for_name::<Postgres<V>, DB>(database, unqualified.clone());
    resolve_table_ids(qualified_id, unqualified_id, || {
        (qualified.map(ToString::to_string), unqualified.to_string())
    })
}

/// Resolve table-name parts carried as wire identifier values.
pub fn resolve_table_parts<V: PgVersion + 'static, DB: DatabaseLike>(
    schema: Option<&str>,
    table: &str,
    database: &DB,
) -> Result<TableId, TableResolutionError> {
    let qualified_id = schema.and_then(|schema| {
        catalog_helpers::table_id_in_schema::<V, DB>(database, Some(schema), table)
    });
    let unqualified_id = catalog_helpers::table_id_in_schema::<V, DB>(database, None, table);
    resolve_table_ids(qualified_id, unqualified_id, || {
        (
            schema.map(|schema| std::format!("{schema}.{table}")),
            table.to_string(),
        )
    })
}

/// Settle the two lookups, building the names a refusal reports only when
/// there is one.
fn resolve_table_ids(
    qualified_id: Option<TableId>,
    unqualified_id: Option<TableId>,
    names: impl FnOnce() -> (Option<String>, String),
) -> Result<TableId, TableResolutionError> {
    match (qualified_id, unqualified_id) {
        (Some(q), Some(u)) if q != u => {
            let (qualified, unqualified) = names();
            Err(TableResolutionError::Ambiguous {
                qualified: qualified.unwrap_or_default(),
                unqualified,
                qualified_id: q,
                unqualified_id: u,
            })
        }
        (Some(q), _) => Ok(q),
        (None, Some(u)) => Ok(u),
        (None, None) => {
            let (qualified, unqualified) = names();
            Err(TableResolutionError::Unknown {
                qualified,
                unqualified,
            })
        }
    }
}
