//! Active tape inspection commands.

use std::path::PathBuf;

use serde::Serialize;

use crate::cassette;
use crate::context::Context;
use crate::error::Result;
use crate::output::CliOutput;

#[derive(Clone, Copy)]
pub enum CurrentField {
    Address,
    Keypair,
}

#[derive(Serialize)]
pub struct CurrentOutput {
    pub address: String,
    pub keypair: PathBuf,
    #[serde(skip_serializing)]
    field: CurrentField,
}

impl CliOutput for CurrentOutput {
    fn print_text(&self) {
        match self.field {
            CurrentField::Address => println!("{}", self.address),
            CurrentField::Keypair => println!("{}", self.keypair.display()),
        }
    }
}

pub fn run(ctx: &Context, field: CurrentField) -> Result<CurrentOutput> {
    let path = ctx.require_cassette(None)?;
    let key = cassette::load(&path)?;
    Ok(CurrentOutput {
        address: key.address().to_string(),
        keypair: path,
        field,
    })
}
