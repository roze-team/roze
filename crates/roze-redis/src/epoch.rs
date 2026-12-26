//! Never reuse an authorization or payload from a previous Redis primary.
//! The replication id must be read on the node executing the key operation.
use super::{fill::reservation, NamespacedRedisClient};
use serde::{de::DeserializeOwned, Serialize};
use std::time::Duration;

macro_rules! primary {
    ($body:literal) => {
        concat!(
            r#"
            local info=redis.call('INFO','replication')
            local id=string.match(info,'master_replid:(%w+)')
            if not id or #id~=40 or string.match(info,'role:(%a+)')~='master' then
                return redis.error_reply('primary identity unavailable')
            end
        "#,
            $body
        )
    };
}

pub enum ModelLookup<T> {
    Hit(T),
    Owner,
    Busy,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Permit {
    Ready,
    Blocked,
    Refresh,
    Wait,
}

impl NamespacedRedisClient {
    /// Reserve and inspect in one round trip. A peer cannot promote a
    /// reservation made on a demoted primary, even after partial resync.
    pub async fn permit(&self, key: &str, nonce: &str, ttl: Duration) -> anyhow::Result<Permit> {
        const READ: &str = primary!(
            r#"
            local value=redis.call('GET',KEYS[1])
            if value==cjson.encode('ready:'..id) then return 1 end
            if value==cjson.encode('blocked:'..id) then return 2 end
            if value and string.sub(value,1,50)=='"refresh:'..id..':' then return 3 end
            redis.call('SET',KEYS[1],cjson.encode('refresh:'..id..':'..ARGV[1]),'PX',ARGV[2])
            return 4
        "#
        );
        let code: i64 = self
            .query(
                redis::cmd("EVAL")
                    .arg(READ)
                    .arg(1)
                    .arg(self.key(key))
                    .arg(nonce)
                    .arg(i64::try_from(ttl.as_millis())?),
            )
            .await?;
        Ok(match code {
            1 => Permit::Ready,
            2 => Permit::Blocked,
            4 => Permit::Refresh,
            _ => Permit::Wait,
        })
    }

    pub async fn finish_permit(&self, key: &str, nonce: &str, ready: bool) -> anyhow::Result<bool> {
        const FINISH: &str = primary!(
            r#"
            if redis.call('GET',KEYS[1])~=cjson.encode('refresh:'..id..':'..ARGV[1]) then return 0 end
            local ttl=redis.call('PTTL',KEYS[1])
            if ttl<=0 then return 0 end
            if ARGV[2]=='1' then
                redis.call('SET',KEYS[1],cjson.encode('ready:'..id),'PX',ttl)
            else
                redis.call('SET',KEYS[1],cjson.encode('blocked:'..id),'PX',math.min(10,ttl))
            end
            return 1
        "#
        );
        Ok(self
            .query(
                redis::cmd("EVAL")
                    .arg(FINISH)
                    .arg(1)
                    .arg(self.key(key))
                    .arg(nonce)
                    .arg(u8::from(ready)),
            )
            .await?)
    }

    /// The reservation becomes a same-slot provenance tag on publication.
    /// Eviction of either half makes the pair a miss. The JSON stays unchanged.
    pub async fn lookup_model<T: DeserializeOwned>(
        &self,
        key: &str,
        nonce: &str,
    ) -> anyhow::Result<ModelLookup<T>> {
        self.lookup_model_at(key, nonce, "").await
    }

    pub async fn lookup_model_at<T: DeserializeOwned>(
        &self,
        key: &str,
        nonce: &str,
        revision: &str,
    ) -> anyhow::Result<ModelLookup<T>> {
        const READ: &str = primary!(
            r#"
            id=id..ARGV[2]
            local tag=redis.call('GET',KEYS[2])
            if tag==id then
                local v=redis.call('GET',KEYS[1])
                if v then return {1,v} end
            end
            if tag and string.sub(tag,1,#id+1)==id..':' then return {2,''} end
            redis.call('DEL',KEYS[1])
            redis.call('SET',KEYS[2],id..':'..ARGV[1],'PX',30000)
            return {0,''}
        "#
        );
        let key = self.key(key);
        let (status, data): (i64, Vec<u8>) = self
            .query(
                redis::cmd("EVAL")
                    .arg(READ)
                    .arg(2)
                    .arg(&key)
                    .arg(reservation(&key))
                    .arg(nonce)
                    .arg(revision),
            )
            .await?;
        Ok(match status {
            1 => ModelLookup::Hit(serde_json::from_slice(&data)?),
            0 => ModelLookup::Owner,
            _ => ModelLookup::Busy,
        })
    }

    pub async fn finish_model<T: Serialize>(
        &self,
        key: &str,
        nonce: &str,
        entry: Option<(&T, Duration)>,
    ) -> anyhow::Result<bool> {
        self.finish_model_at(key, nonce, entry, "").await
    }

    pub async fn finish_model_at<T: Serialize>(
        &self,
        key: &str,
        nonce: &str,
        entry: Option<(&T, Duration)>,
        revision: &str,
    ) -> anyhow::Result<bool> {
        const FINISH: &str = primary!(
            r#"
            id=id..ARGV[4]
            if redis.call('GET',KEYS[2])~=id..':'..ARGV[1] then return 0 end
            redis.call('DEL',KEYS[2])
            if ARGV[3]=='0' then return 0 end
            if not redis.call('SET',KEYS[1],ARGV[2],'NX','PX',ARGV[3]) then return 0 end
            redis.call('SET',KEYS[2],id,'PX',ARGV[3])
            return 1
        "#
        );
        let key = self.key(key);
        let (value, ms) = match entry {
            Some((v, ttl)) => (
                serde_json::to_vec(v)?,
                i64::try_from(ttl.as_millis().max(1))?,
            ),
            None => (Vec::new(), 0),
        };
        Ok(self
            .query(
                redis::cmd("EVAL")
                    .arg(FINISH)
                    .arg(2)
                    .arg(&key)
                    .arg(reservation(&key))
                    .arg(nonce)
                    .arg(value)
                    .arg(ms)
                    .arg(revision),
            )
            .await?)
    }
}
