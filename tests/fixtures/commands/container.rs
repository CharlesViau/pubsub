type Error = Box<dyn std::error::Error + Send + Sync>;

pub struct Container<Run: FnMut(&[&str]) -> Result<String, Error>> {
    name: Option<String>,
    command: Run,
}

impl<Run: FnMut(&[&str]) -> Result<String, Error>> Container<Run> {
    pub fn create(name: String, arguments: &[&str], command: Run) -> Result<Self, Error> {
        let mut container = Self {
            name: Some(name),
            command,
        };
        let mut create = vec![
            "create",
            "--name",
            container.name.as_deref().expect("the container is owned"),
        ];
        create.extend_from_slice(arguments);
        (container.command)(&create)?;
        Ok(container)
    }

    pub fn name(&self) -> &str {
        self.name.as_deref().expect("the container is owned")
    }

    pub fn remove(mut self) -> Result<(), Error> {
        self.remove_owned()
    }

    fn remove_owned(&mut self) -> Result<(), Error> {
        let Some(name) = self.name.as_deref() else {
            return Ok(());
        };
        (self.command)(&["rm", "--force", name])?;
        self.name = None;
        Ok(())
    }
}

impl<Run: FnMut(&[&str]) -> Result<String, Error>> Drop for Container<Run> {
    fn drop(&mut self) {
        if let Err(error) = self.remove_owned() {
            eprintln!("Could not remove test container {}: {error}", self.name());
        }
    }
}
