use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::Arc,
};

/// A collection of shared resources, indexed by type
#[derive(Clone, Default)]
pub(crate) struct Resources(HashMap<TypeId, Arc<dyn Any + Send + Sync>>);

impl Resources {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn insert<R>(&mut self, res: R)
    where
        R: Send + Sync + 'static,
    {
        let type_id = TypeId::of::<R>();
        self.0.insert(type_id, Arc::new(res));
    }

    pub(crate) fn get<R>(&self) -> Option<Arc<R>>
    where
        R: Send + Sync + 'static,
    {
        let type_id = TypeId::of::<R>();
        self.0
            .get(&type_id)
            .and_then(|res| Arc::clone(res).downcast::<R>().ok())
    }
}
