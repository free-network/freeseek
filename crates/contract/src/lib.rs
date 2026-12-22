//! freeseek's Freenet contract. One code for every instance; the parameters
//! ([`freeseek_types::Params`]) say whether it holds the user directory of a week or a chat
//! room's messages of a day. State, summary and delta are postcard-encoded item lists.

use freeseek_types::directory::Directory;
use freeseek_types::room::{self, Room};
use freeseek_types::set::{Item, Set};
use freeseek_types::Params;
use freenet_stdlib::prelude::*;

pub struct Contract;

fn params(parameters: &Parameters) -> Result<Params, ContractError> {
    Params::decode(parameters.as_ref()).map_err(|e| ContractError::Deser(format!("parameters: {e}")))
}

fn deser(e: freeseek_types::set::Error) -> ContractError {
    ContractError::Deser(format!("{e:?}"))
}

/// Merges every update into `state`; items failing `keep` (another room's messages) are dropped.
fn update<T: Item>(state: &[u8], data: Vec<UpdateData>, keep: impl Fn(&T) -> bool) -> Result<UpdateModification<'static>, ContractError> {
    let mut set = Set::<T>::decode(state).map_err(deser)?;
    for update in data {
        let items: Vec<Vec<T>> = match update {
            UpdateData::State(s) => vec![Set::<T>::decode_delta(s.as_ref()).map_err(deser)?],
            UpdateData::Delta(d) => vec![Set::<T>::decode_delta(d.as_ref()).map_err(deser)?],
            UpdateData::StateAndDelta { state, delta } => vec![
                Set::<T>::decode_delta(state.as_ref()).map_err(deser)?,
                Set::<T>::decode_delta(delta.as_ref()).map_err(deser)?,
            ],
            _ => continue, // no related contracts
        };
        set.merge(items.into_iter().flatten().filter(&keep));
    }
    Ok(UpdateModification::valid(State::from(set.encode())))
}

fn summarize<T: Item>(state: &[u8]) -> Result<StateSummary<'static>, ContractError> {
    let set = Set::<T>::decode(state).map_err(deser)?;
    Ok(StateSummary::from(Set::<T>::encode_summary(&set.summary())))
}

fn delta<T: Item>(state: &[u8], summary: &[u8]) -> Result<StateDelta<'static>, ContractError> {
    let set = Set::<T>::decode(state).map_err(deser)?;
    let summary = Set::<T>::decode_summary(summary).map_err(deser)?;
    Ok(StateDelta::from(Set::<T>::encode_delta(&set.delta(&summary))))
}

#[contract]
impl ContractInterface for Contract {
    fn validate_state(parameters: Parameters<'static>, state: State<'static>, _related: RelatedContracts<'static>) -> Result<ValidateResult, ContractError> {
        let valid = match params(&parameters)? {
            Params::Directory { .. } => Directory::decode(state.as_ref()).is_ok(),
            Params::Room { name, .. } => Room::decode(state.as_ref()).is_ok_and(|r| r.items().all(room::for_room(&name))),
        };
        Ok(if valid { ValidateResult::Valid } else { ValidateResult::Invalid })
    }

    fn update_state(parameters: Parameters<'static>, state: State<'static>, data: Vec<UpdateData<'static>>) -> Result<UpdateModification<'static>, ContractError> {
        match params(&parameters)? {
            Params::Directory { .. } => update::<freeseek_types::directory::Entry>(state.as_ref(), data, |_| true),
            Params::Room { name, .. } => update::<room::Message>(state.as_ref(), data, room::for_room(&name)),
        }
    }

    fn summarize_state(parameters: Parameters<'static>, state: State<'static>) -> Result<StateSummary<'static>, ContractError> {
        match params(&parameters)? {
            Params::Directory { .. } => summarize::<freeseek_types::directory::Entry>(state.as_ref()),
            Params::Room { .. } => summarize::<room::Message>(state.as_ref()),
        }
    }

    fn get_state_delta(parameters: Parameters<'static>, state: State<'static>, summary: StateSummary<'static>) -> Result<StateDelta<'static>, ContractError> {
        match params(&parameters)? {
            Params::Directory { .. } => delta::<freeseek_types::directory::Entry>(state.as_ref(), summary.as_ref()),
            Params::Room { .. } => delta::<room::Message>(state.as_ref(), summary.as_ref()),
        }
    }
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::{Signer, SigningKey};
    use freeseek_types::directory::{Entry, Profile};
    use freeseek_types::room::{Message, Said};
    use freeseek_types::{signed_message, DIRECTORY_DOMAIN, ROOM_DOMAIN};

    use super::*;

    fn entry(key: &SigningKey, seen: u64) -> Entry {
        let profile = Profile { nick: "a".into(), hint: String::new(), files: 0, bytes: 0, seen };
        let sig = key.sign(&signed_message(DIRECTORY_DOMAIN, &Entry::signed_data(&profile))).to_bytes().to_vec();
        Entry { key: key.verifying_key().to_bytes(), profile, sig }
    }

    fn message(key: &SigningKey, room: &str, ts: u64) -> Message {
        let said = Said { room: room.into(), nick: "a".into(), text: "hi".into(), ts };
        let sig = key.sign(&signed_message(ROOM_DOMAIN, &Message::signed_data(&said))).to_bytes().to_vec();
        Message { key: key.verifying_key().to_bytes(), said, sig }
    }

    fn state_of(modification: UpdateModification) -> Vec<u8> {
        modification.new_state.expect("a new state").as_ref().to_vec()
    }

    #[test]
    fn directory_updates_merge_and_sync_by_delta() {
        let params = Parameters::from(Params::directory(1).encode());
        let (a, b) = (SigningKey::generate(&mut rand::rngs::OsRng), SigningKey::generate(&mut rand::rngs::OsRng));
        let empty = State::from(vec![]);
        assert!(matches!(Contract::validate_state(params.clone(), empty.clone(), RelatedContracts::default()), Ok(ValidateResult::Valid)));

        let delta = StateDelta::from(Directory::encode_delta(&[entry(&a, 1), entry(&b, 2)]));
        let state = state_of(Contract::update_state(params.clone(), empty.clone(), vec![UpdateData::Delta(delta)]).unwrap());
        assert!(matches!(Contract::validate_state(params.clone(), State::from(state.clone()), RelatedContracts::default()), Ok(ValidateResult::Valid)));

        // A peer that has only A's entry gets B's in the delta.
        let theirs = state_of(Contract::update_state(params.clone(), empty, vec![UpdateData::Delta(StateDelta::from(Directory::encode_delta(&[entry(&a, 1)])))]).unwrap());
        let summary = Contract::summarize_state(params.clone(), State::from(theirs)).unwrap();
        let d = Contract::get_state_delta(params.clone(), State::from(state), summary).unwrap();
        let missing = Directory::decode_delta(d.as_ref()).unwrap();
        assert_eq!(missing, vec![entry(&b, 2)]);

        // A tampered state is invalid.
        let mut forged = entry(&a, 3);
        forged.profile.nick = "mallory".into();
        let bad = State::from(Directory::encode_delta(&[forged]));
        assert!(matches!(Contract::validate_state(params, bad, RelatedContracts::default()), Ok(ValidateResult::Invalid)));
    }

    #[test]
    fn rooms_keep_their_own_messages_only() {
        let params = Parameters::from(Params::room("lobby", 9).encode());
        let a = SigningKey::generate(&mut rand::rngs::OsRng);
        let delta = StateDelta::from(Room::encode_delta(&[message(&a, "lobby", 1), message(&a, "elsewhere", 2)]));
        let state = state_of(Contract::update_state(params.clone(), State::from(vec![]), vec![UpdateData::Delta(delta)]).unwrap());
        let room = Room::decode(&state).unwrap();
        assert_eq!(room.len(), 1);
        let smuggled = State::from(Room::encode_delta(&[message(&a, "elsewhere", 2)]));
        assert!(matches!(Contract::validate_state(params, smuggled, RelatedContracts::default()), Ok(ValidateResult::Invalid)));
    }
}
