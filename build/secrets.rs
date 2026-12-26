//! Which messages hold a password or a token.

use std::collections::HashSet;

use protox::prost_reflect::{DescriptorPool, Kind};

/// The fields that are secrets, when they are texts.
const SECRETS: [&str; 12] = [
    "access_token",
    "client_secret",
    // That of a second factor, and the one with which a plant gateway joins.
    "code",
    // Whoever has them accepts an invitation.
    "invitation",
    "link",
    "old_password",
    "password",
    "pin",
    "recovery_codes",
    "refresh_token",
    "secret",
    "token",
];

/// The secret of a plugin, whose field is not called as one.
const SECRET: &str = "SecretValue";

/// Those with a secret, also inside another message.
pub(crate) fn messages(pool: &DescriptorPool) -> Vec<String> {
    let mut found = HashSet::new();
    loop {
        let before = found.len();
        for message in pool.all_messages() {
            let holds = message.fields().any(|field| match field.kind() {
                Kind::String => SECRETS.contains(&field.name()),
                Kind::Message(inside) => found.contains(inside.full_name()),
                _ => false,
            });
            if holds || message.name() == SECRET {
                found.insert(message.full_name().to_owned());
            }
        }
        if found.len() == before {
            let mut found: Vec<String> = found.iter().map(|name| format!(".{name}")).collect();
            found.sort();
            return found;
        }
    }
}

/// Their `Debug`, which shows nothing.
pub(crate) fn opaque(messages: &[String]) -> String {
    let names = messages.iter().filter_map(|name| name.rsplit('.').next());
    let implementation = |name: &str| {
        format!(
            "impl ::core::fmt::Debug for {name} {{\n    \
             fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {{\n        \
             f.debug_struct({name:?}).finish_non_exhaustive()\n    }}\n}}\n"
        )
    };
    names.map(implementation).collect()
}
