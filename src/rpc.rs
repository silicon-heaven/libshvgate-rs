use std::sync::Arc;

use futures::future::BoxFuture;
use shvclient::ClientCommandSender;
use shvclient::appnodes::DOT_APP_METHODS;
use shvclient::clientnode::{Method, RequestHandlerResult, SIG_CHNG, StaticNode, err_unresolved_request};
use shvclient::shvproto::{DateTime, RpcValue};
use shvrpc::metamethod::{AccessLevel, MetaMethod, Flags as MetaMethodFlags};
use shvrpc::rpc::ShvRI;
use shvrpc::rpcmessage::{RpcError, RpcErrorCode};
use shvrpc::util::children_on_path;
use shvrpc::{RpcMessage, RpcMessageMetaTags as _};

use crate::data::to_snapshot_entry;
use crate::fs::fs_request_handler;
use crate::tree::method_has_signal;

pub(crate) async fn rpc_handler(
    rq: RpcMessage,
    client_cmd_tx: ClientCommandSender,
    gate_ctx: Arc<crate::GateContext>,
    app_rpc_handler: Option<RpcHandler>,
) -> RequestHandlerResult
{
    // Root node methods
    const METH_VERSION: &str = "version";
    const METH_UPTIME: &str = "uptime";

    // .history methods
    const METH_GET_SNAPSHOT: &str = "getSnapshot";
    const SNAPSHOT_PARAM_TIME: i32 = 1;
    const SNAPSHOT_PARAM_RI: i32 = 2;

    let path = rq.shv_path().map_or_else(String::new, String::from);
    let method = Method::from_request(&rq);
    let param = rq.param().cloned();

    match NodeType::from_path(&path) {
        NodeType::Root => {
            const METHODS: &[MetaMethod] = &[
                MetaMethod::new_static(METH_VERSION, MetaMethodFlags::None, AccessLevel::Read, "Null", "String", &[], ""),
                MetaMethod::new_static(METH_UPTIME, MetaMethodFlags::None, AccessLevel::Read, "Null", "String", &[], ""),
            ];
            match method {
                Method::Dir(dir) => dir.resolve(METHODS),
                Method::Ls(ls) => {
                    let ls_handler = async move || {
                        let mut nodes = vec![".app".to_string(), ".history".to_string()];
                        nodes.extend(children_on_path(&gate_ctx.tree_definition().nodes_description, "").unwrap_or_default());
                        Ok(nodes)
                    };
                    ls.resolve(METHODS, ls_handler)
                }
                Method::Other(m) => match m.method() {
                    METH_VERSION => m.resolve(METHODS, async || Ok(env!("CARGO_PKG_VERSION"))),
                    METH_UPTIME => m.resolve(METHODS, async move || Ok(
                            humantime::format_duration(
                                std::time::Duration::from_secs(gate_ctx.start_time.elapsed().as_secs())
                            )
                            .to_string())
                    ),
                    _ => err_unresolved_request(),
                }
            }
        }
        NodeType::DotApp => {
            match method {
                Method::Dir(dir) => dir.resolve(DOT_APP_METHODS),
                Method::Ls(ls) => ls.resolve(DOT_APP_METHODS, async move || Ok(vec![])),
                Method::Other(m) => m.resolve_opt(DOT_APP_METHODS, async move ||
                    DOT_APP_NODE.process_request(rq, client_cmd_tx).await
                ),
            }
        }
        NodeType::DotHistory => {
            const METHODS: &[MetaMethod] = &[
                MetaMethod::new_static(METH_GET_SNAPSHOT, MetaMethodFlags::None, AccessLevel::Read, "IMap|Null", "List", &[], ""),
            ];
            match method {
                Method::Dir(dir) => dir.resolve(METHODS),
                Method::Ls(ls) => ls.resolve(METHODS, async move || Ok(vec![".files".into()])),
                Method::Other(m) if m.method() == METH_GET_SNAPSHOT => {
                    m.resolve(METHODS, async move || {
                        let ri_glob = if let Some(param) = param.as_ref().filter(|p| !p.is_null()) {
                            if !param.is_imap() {
                                return Err(RpcError::new(RpcErrorCode::InvalidParam, "getSnapshot expects an IMap or null."));
                            }
                            let params = param.as_imap();
                            if params.get(&SNAPSHOT_PARAM_TIME).is_some_and(|time| !time.is_null()) {
                                return Err(RpcError::new(RpcErrorCode::NotImplemented, "getSnapshot does not support a non-null Time parameter."));
                            }
                            if params.keys().any(|&key| !matches!(key, SNAPSHOT_PARAM_TIME | SNAPSHOT_PARAM_RI)) {
                                return Err(RpcError::new(RpcErrorCode::InvalidParam, "getSnapshot only accepts Time (1) and Ri (2)."));
                            }
                            params.get(&SNAPSHOT_PARAM_RI)
                                .filter(|ri| !ri.is_null())
                                .map(|value| {
                                    ShvRI::try_from(value)
                                        .map_err(|err| RpcError::new(RpcErrorCode::InvalidParam, err))?
                                        .to_glob()
                                        .map_err(|err| RpcError::new(RpcErrorCode::InvalidParam, err))
                                })
                                .transpose()?
                        } else {
                            None
                        };
                        let ts = DateTime::now();
                        let snapshot = gate_ctx.get_snapshot_values();
                        Ok(snapshot
                            .into_iter()
                            .filter(|(path, method, _)| {
                                ri_glob.as_ref().is_none_or(|glob| {
                                    ShvRI::from_path_method_signal(path, method, Some(SIG_CHNG))
                                        .is_ok_and(|ri| glob.match_shv_ri(&ri))
                                })
                            })
                            .map(|(path, method, value)| to_snapshot_entry(ts, path, method, value))
                            .collect::<Vec<_>>()
                        )
                    })
                }
                Method::Other(_) => err_unresolved_request(),
            }
        }
        NodeType::DotHistoryFiles(sub_path) => {
            fs_request_handler(&gate_ctx.journal_config.root_path, sub_path, method, param).await
        }
        NodeType::Device => {
            let nodes_description = &gate_ctx.tree_definition().nodes_description;
            let Some(children) = children_on_path(nodes_description, &path) else {
                return err_unresolved_request()
            };
            let methods = nodes_description
                .get(&path)
                .map_or_else(Vec::default, |descr| descr.methods.clone());
            match method {
                Method::Dir(dir) => dir.resolve(methods),
                Method::Ls(ls) => ls.resolve(methods, async move || Ok(children)),
                Method::Other(m) => {
                    let Some(mm) = methods.iter().find(|mm| mm.name == m.method()) else {
                        return err_unresolved_request()
                    };
                    let is_user_id_required = mm.flags.contains(MetaMethodFlags::UserIDRequired);
                    let log_user_command = async move |gate_data: &Arc<crate::data::GateContext>, rq: &RpcMessage, client_cmd_tx: &ClientCommandSender| {
                        if is_user_id_required {
                            // Log commands that require user ID in the request metadata
                            gate_data
                                .log_command(rq, client_cmd_tx)
                                .await
                                .unwrap_or_else(log_err);
                        }
                    };
                    let method = m.method().to_owned();
                    if method_has_signal(mm, SIG_CHNG) {
                        m.resolve(methods, async move || {
                            log_user_command(&gate_ctx, &rq, &client_cmd_tx).await;
                            Ok(gate_ctx.cached_value(path, method))
                        })
                    } else {
                        m.resolve(methods, async move || {
                            log_user_command(&gate_ctx, &rq, &client_cmd_tx).await;
                            let Some(app_handler) = app_rpc_handler else {
                                return Err(RpcError::new(
                                        RpcErrorCode::NotImplemented,
                                        format!("'{path}:{method}()' is defined but not implemented")
                                ))
                            };
                            app_handler(path, method, param, client_cmd_tx, gate_ctx).await
                        })
                    }
                }
            }
        }
    }
}

pub(crate) fn log_err(msg: impl std::fmt::Display) {
    log::error!("{msg}");
}

static DOT_APP_NODE: std::sync::LazyLock<shvclient::appnodes::DotAppNode> = std::sync::LazyLock::new(||
    shvclient::appnodes::DotAppNode::new("shvgate-rs")
);

enum NodeType<'a> {
    Root,
    DotApp,
    DotHistory,
    DotHistoryFiles(&'a str),
    Device,
}

impl<'a> NodeType<'a> {
    fn from_path(path: &'a str) -> Self {
        match path {
            "" => Self::Root,
            ".app" => Self::DotApp,
            ".history" => Self::DotHistory,
            _ => {
                if let Some(rest) = path.strip_prefix(".history/.files") {
                    if rest.is_empty() {
                        return Self::DotHistoryFiles("")
                    }

                    if let Some(rest) = rest.strip_prefix('/') {
                        return Self::DotHistoryFiles(rest)
                    }
                }
                Self::Device
            }
        }
    }
}

pub type RpcResult = Result<RpcValue, RpcError>;
pub type RpcResultFuture = BoxFuture<'static, RpcResult>;
pub type RpcHandler = Arc<dyn Fn(String, String, Option<RpcValue>, ClientCommandSender, Arc<crate::GateContext>) -> RpcResultFuture + Send + Sync>;
