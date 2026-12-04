//! Projects that share one directory on this machine, whatever harness lists
//! them.
//!
//! Two harnesses working in the same local directory are one place to a
//! person. A remote path names a directory on another machine, so remote
//! projects are never merged, even when the spelling matches.

use std::cmp::Reverse;
use std::collections::HashMap;

use identity::ProjectId;
use identity::ServerId;

use crate::overview::OverviewProject;
use crate::overview::OverviewSession;
use crate::overview::ServerLocality;
use crate::overview::SessionOverview;

/// What makes one group distinct.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum DirectoryKey {
    /// A directory on this machine, in a comparable spelling.
    Local(String),
    /// One server's own project.
    Server {
        server: ServerId,
        project: ProjectId,
        location: String,
    },
}

/// One or more projects shown as a single place.
#[derive(Debug)]
pub struct DirectoryGroup<'a> {
    pub key: DirectoryKey,
    /// Never empty, in the overview's deterministic order.
    pub projects: Vec<&'a OverviewProject>,
}

impl<'a> DirectoryGroup<'a> {
    /// The member that supplies the group's spelling and locality.
    #[must_use]
    pub fn first(&self) -> &'a OverviewProject {
        self.projects[0]
    }

    /// Most recent activity of any session in the group.
    #[must_use]
    pub fn updated_ms(&self) -> i64 {
        self.projects
            .iter()
            .flat_map(|project| project.sessions.iter())
            .map(|session| session.updated_ms)
            .max()
            .unwrap_or(0)
    }

    /// The group's rows. One project keeps its server's order; several are
    /// interleaved newest first.
    #[must_use]
    pub fn sessions(&self) -> Vec<&'a OverviewSession> {
        let mut sessions: Vec<&OverviewSession> = self
            .projects
            .iter()
            .flat_map(|project| project.sessions.iter())
            .collect();
        if self.projects.len() > 1 {
            sessions.sort_by_key(|session| Reverse(session.updated_ms));
        }
        sessions
    }
}

/// Separators and, for Windows paths, letter case do not name another
/// directory.
fn comparable(location: &str) -> String {
    let drive = location.as_bytes().get(1) == Some(&b':');
    let windows = drive || location.starts_with("\\\\");
    let mut path = if windows {
        location.replace('\\', "/").to_lowercase()
    } else {
        location.to_owned()
    };
    while path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    path
}

fn key(project: &OverviewProject) -> DirectoryKey {
    if project.locality == ServerLocality::Local && !project.location.is_empty() {
        return DirectoryKey::Local(comparable(&project.location));
    }
    DirectoryKey::Server {
        server: project.server,
        project: project.project_id.clone(),
        location: project.location.clone(),
    }
}

impl SessionOverview {
    /// Projects grouped by directory, most recently active first.
    #[must_use]
    pub fn directory_groups(&self) -> Vec<DirectoryGroup<'_>> {
        let mut groups: Vec<DirectoryGroup<'_>> = Vec::new();
        let mut seen: HashMap<DirectoryKey, usize> = HashMap::new();
        for project in self.projects() {
            let key = key(project);
            match seen.get(&key) {
                Some(&index) => groups[index].projects.push(project),
                None => {
                    seen.insert(key.clone(), groups.len());
                    groups.push(DirectoryGroup {
                        key,
                        projects: vec![project],
                    });
                }
            }
        }
        groups.sort_by_cached_key(|group| (Reverse(group.updated_ms()), group.key.clone()));
        groups
    }
}

#[cfg(test)]
mod tests {
    use super::comparable;

    #[test]
    fn windows_spellings_of_one_directory_compare_equal() {
        assert_eq!(comparable("C:\\Work\\App\\"), comparable("c:/work/app"));
    }

    #[test]
    fn other_paths_keep_their_case() {
        assert_ne!(comparable("/srv/App"), comparable("/srv/app"));
        assert_eq!(comparable("/srv/app/"), "/srv/app");
        assert_eq!(comparable("/"), "/");
    }
}
