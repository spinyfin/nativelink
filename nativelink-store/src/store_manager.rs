// Copyright 2024 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use core::fmt::{Debug, Formatter};
use core::future::Future;
use core::pin::Pin;
use std::collections::HashMap;
use std::sync::Arc;

use futures::future::join_all;
use nativelink_error::{Code, Error, make_err};
use nativelink_metric::{MetricsComponent, RootMetricsComponent};
use nativelink_util::store_trait::Store;
use parking_lot::{Mutex, RwLock};

pub type StoreShutdownHook =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Default)]
struct ShutdownHooks(Mutex<Vec<StoreShutdownHook>>);

impl Debug for ShutdownHooks {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ShutdownHooks")
            .field("len", &self.0.lock().len())
            .finish()
    }
}

#[derive(Debug, Default, MetricsComponent)]
pub struct StoreManager {
    #[metric]
    stores: RwLock<HashMap<String, Store>>,
    shutdown_hooks: ShutdownHooks,
}

impl StoreManager {
    pub fn new() -> Self {
        Self {
            stores: RwLock::new(HashMap::new()),
            shutdown_hooks: ShutdownHooks::default(),
        }
    }

    pub fn add_store(&self, name: &str, store: Store) -> Result<(), Error> {
        let mut stores = self.stores.write();
        if stores.contains_key(name) {
            return Err(make_err!(
                Code::AlreadyExists,
                "Store name '{name}' already exists in the store manager"
            ));
        }
        stores.insert(name.to_string(), store);
        Ok(())
    }

    pub fn get_store(&self, name: &str) -> Option<Store> {
        let stores = self.stores.read();
        if let Some(store) = stores.get(name) {
            return Some(store.clone());
        }
        None
    }

    pub fn register_shutdown_hook(&self, hook: StoreShutdownHook) {
        self.shutdown_hooks.0.lock().push(hook);
    }

    pub async fn shutdown(&self) {
        let hooks = self.shutdown_hooks.0.lock().clone();
        join_all(hooks.into_iter().map(|hook| hook())).await;
    }

    pub async fn run_post_init(&self) -> Result<(), Error> {
        let stores = {
            let lock = self.stores.read();
            lock.values().cloned().collect::<Vec<_>>()
        };
        for store in stores {
            store.into_inner().post_init().await?;
        }
        Ok(())
    }
}

impl RootMetricsComponent for StoreManager {}
