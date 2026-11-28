use sqlx::SqlitePool;

use super::account_id_from_env;

/// `restore-stranded-gtd [<intent-id> --reason <text> [--apply]]`.
pub async fn run(pool: &SqlitePool) -> Result<(), polycopy_engine::copytrading::PersistentError> {
    use polycopy_engine::copytrading::persistent::{
        find_stranded_gtd_intents, restore_stranded_gtd_intent,
    };
    let account_id = account_id_from_env()?;
    let args = std::env::args().skip(2).collect::<Vec<_>>();
    if args.is_empty() {
        let found = find_stranded_gtd_intents(pool, account_id).await?;
        if found.is_empty() {
            println!("no stranded GTD intents for account_id={account_id}");
        }
        for s in found {
            println!(
                "stranded: intent_id={} gtd_attempt_id={} superseded_fak_attempts={:?} open_cases={:?}",
                s.intent_id, s.gtd_attempt_id, s.superseded_attempt_ids, s.case_ids
            );
        }
    } else {
        let usage = || {
            polycopy_engine::copytrading::PersistentError::Config(
            "usage: persistent_control restore-stranded-gtd [<intent-id> --reason <text> [--apply]]".to_owned())
        };
        let intent_id = args[0].parse::<i64>().map_err(|_| usage())?;
        let mut reason = Vec::new();
        let mut apply = false;
        let mut index = 1;
        while index < args.len() {
            match args[index].as_str() {
                "--apply" => apply = true,
                "--reason" => {}
                other if index > 1 && args[1] == "--reason" => reason.push(other.to_owned()),
                _ => return Err(usage()),
            }
            index += 1;
        }
        let reason = reason.join(" ");
        if reason.trim().is_empty() {
            return Err(usage());
        }
        let found = find_stranded_gtd_intents(pool, account_id).await?;
        let Some(s) = found.into_iter().find(|s| s.intent_id == intent_id) else {
            return Err(polycopy_engine::copytrading::PersistentError::Config(
                format!("intent {intent_id} does not have the stranded GTD shape; nothing changed"),
            ));
        };
        if !apply {
            println!(
                "dry run: would set intent_id={} back to in_progress so GTD attempt {} resumes polling; superseded FAK case(s) {:?} stay open. Re-run with --apply.",
                s.intent_id, s.gtd_attempt_id, s.case_ids
            );
        } else {
            let s = restore_stranded_gtd_intent(pool, account_id, intent_id, &reason).await?;
            println!(
                "restored: intent_id={} is in_progress; GTD attempt {} will be polled; case(s) {:?} remain open for review. No order was signed, submitted or cancelled.",
                s.intent_id, s.gtd_attempt_id, s.case_ids
            );
        }
    }
    Ok(())
}
