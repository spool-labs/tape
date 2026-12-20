//! `tape stake advance-pool` — advance a node's staking pool to the current epoch.

use ratatui::text::Text;
use serde::Serialize;

use crate::commands::stake::resolve_pool_address;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::output::CliOutput;
use crate::style;
use crate::ui::receipt::{Receipt, Row};
use crate::ui::styled::Styled;
use crate::ui::theme::Theme;

#[derive(Serialize)]
pub struct AdvancePoolOutput {
    pub pool: String,
    pub epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explorer: Option<String>,
}

impl CliOutput for AdvancePoolOutput {
    fn print_text(&self) {
        println!("pool:             {}", style::id(&self.pool));
        println!("epoch:            {}", self.epoch);
        if let Some(url) = &self.explorer {
            println!("explorer:         {url}");
        }
    }
}

impl Styled for AdvancePoolOutput {
    fn styled(&self, theme: &Theme) -> Text<'static> {
        let mut rows = vec![Row::text("pool", &self.pool)];
        if let Some(url) = &self.explorer {
            rows.push(Row::text("explorer", url));
        }
        let receipt = Receipt {
            headline: "pool advanced".to_string(),
            facts: vec![format!("epoch {}", self.epoch)],
            rows,
        };
        receipt.to_text(theme)
    }
}

pub async fn run_advance_pool(ctx: &Context, pool_raw: &str) -> Result<AdvancePoolOutput> {
    let _ = ctx.payer()?;
    let sdk = ctx.sdk()?;
    let rpc = sdk.rpc();

    let pool = resolve_pool_address(rpc, pool_raw).await?;
    let current_epoch = rpc.get_system().await.map_err(Error::Rpc)?.current_epoch;

    sdk.advance_pool(pool).await?;

    let pool_str = pool.to_string();
    let explorer = ctx.explorer_account_url(&pool_str);

    Ok(AdvancePoolOutput {
        pool: pool_str,
        epoch: current_epoch.as_u64(),
        explorer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advance_pool_receipt_shows_pool_and_epoch() {
        let out = AdvancePoolOutput {
            pool: "Pool111".to_string(),
            epoch: 27,
            explorer: Some("https://explorer.tape.network/account/Pool111".to_string()),
        };
        let lines: Vec<String> = out
            .styled(&Theme::bare())
            .lines
            .into_iter()
            .map(|l| l.to_string().trim_end().to_string())
            .collect();
        assert_eq!(
            lines,
            [
                "  ✓ pool advanced   epoch 27",
                "    pool      Pool111",
                "    explorer  https://explorer.tape.network/account/Pool111",
            ]
        );
    }
}
