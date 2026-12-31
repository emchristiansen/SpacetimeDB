//! The database is still private to its launcher when it samples the generation.
//! Only a committed callback may advance it.
use super::ArgsTuple;
use crate::db::relational_db::{MutTx, RelationalDB};
use spacetimedb_datastore::locking_tx_datastore::state_view::StateView;
use spacetimedb_datastore::system_tables::{StVarFields, StVarName, StVarRow, ST_VAR_ID};
use spacetimedb_lib::st_var::StVarValue;
use spacetimedb_sats::AlgebraicValue;

const GENERATION: StVarName = StVarName::RecoveryGeneration;

pub(super) fn next(state: &impl StateView) -> anyhow::Result<u64> {
    let name = GENERATION.into();
    let mut rows = state.iter_by_col_eq(ST_VAR_ID, StVarFields::Name, &name)?;
    let Some(row) = rows.next() else {
        return Ok(1);
    };
    let StVarValue::U64(previous) = StVarRow::try_from(row?)?.value else {
        anyhow::bail!("invalid database recovery generation");
    };
    previous
        .checked_add(1)
        .ok_or_else(|| anyhow::anyhow!("database recovery generation exhausted"))
}

pub(super) fn record(db: &RelationalDB, tx: &mut MutTx, args: &ArgsTuple) -> anyhow::Result<()> {
    let generation = next(tx)?;
    anyhow::ensure!(
        args.tuple.elements.as_ref() == [AlgebraicValue::U64(generation)],
        "stale database recovery generation"
    );
    let row = |value| StVarRow {
        name: GENERATION,
        value: StVarValue::U64(value),
    };
    if generation > 1 {
        let deleted = db.delete_by_rel(tx, ST_VAR_ID, [row(generation - 1).into()]);
        anyhow::ensure!(deleted == 1, "missing previous recovery generation");
    }
    tx.insert_via_serialize_bsatn(ST_VAR_ID, &row(generation))?;
    Ok(())
}
