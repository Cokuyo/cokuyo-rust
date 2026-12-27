# Changelog

## 0.11.0

- `get_updates`, `check_updates`, `install_update` and `update_gateways`, in `Client::api`: the
  newer versions of a server, asking for one, and updating its plant gateways one after another.

## 0.10.0

- It speaks the protocol `lirays.v1`, of LiRAYS Scada 0.9.
- The examples read `LIRAYS_ADDRESS`, `LIRAYS_TOKEN` and `LIRAYS_KEY`.

## 0.9.0

- What the `cokuyo` command needs to log in with a browser, where the person allows it. It is not
  for other programs, which have a token.
- The errors have the reasons `CommandLoginEnded` and `WrongCommandCode`.
- `update_provider` takes another `client_id`.
- `Plugin`, in `list_plugins`, says how it works, in `guide`, and what its points can be, in
  `slots`.

## 0.8.0

- `Login::code`: the code of the second factor of a person, when the server asks for one.
- `invite_user` and `delete_user_second_factor`, in `Client::api`. A user that is created without
  a password gets an invitation, by email or as a link to give them.
- The providers of single sign-on of a tenant, in `Client::api`: `list_providers`,
  `create_provider`, `update_provider` and `delete_provider`.
- The control room screens, in `Client::api`: `list_screens`, `register_screen`, `update_screen`
  and `revoke_screen`.
- Finding variables and putting them in order, in `Client::api`: `find_variables`.
- `browse` can give only the folders, and says how much each one has inside.
- `browse` and `describe_variables` say what the account may do there, in `actions`.
- `import_namespace` can only check a YAML, without changing anything, and says how much it
  creates.
- The views that the operators see, in `Client::api`: `list_views`, also only those that use a
  variable, `get_view`, `create_view`, `update_view` and `delete_view`, and the first one of
  each role with `list_entry_views` and `update_entry_views`.
- The images and the symbols that a tenant gives to its views, in `Client::api`: `list_graphics`,
  `get_graphic`, `get_graphic_file`, `create_graphic`, `update_graphic` and `delete_graphic`.
  A view says which ones it has, in `graphic` of its elements and in `graphics`.
- The copies of a whole tenant, in `Client::api`: `list_backups` and `create_backup`, for those
  that the server keeps, `export_tenant`, for a file with everything, and
  `start_tenant_import`, `add_tenant_import_part` and `finish_tenant_import`, which put such a
  file in the place of what a tenant has.
- `list_event_authors`, in `Client::api`: the accounts and the integrations whose events can be
  looked for.
- `is_still` of a view, for one where nothing moves.
- `Client::account` also gives the email, the roles and the preferences of a person, and
  `Client::change_preferences` changes their language and theme.
- `ServerError` has the `reason` of the error and its `details`, for a program that explains
  it in another language.

## 0.7.0

- The plant gateways, in `Client::api`: they are added, shown and removed, and a new code
  lets another computer take the place of one.
- `gateway` of an integration says in which gateway it runs, and its state may be `Offline`.
- `buffer` of a gateway: how it keeps on disk what it cannot send without a connection, and
  how full that is.
- The update of a gateway from its server: `create_release` and `add_release_part` give the
  server the file, and `start_gateway_update` takes a gateway to it.

## 0.6.0

- `Client::follow_alarms`: the alarms of a folder that need attention, kept up to date.
- `Client::acknowledge`, `shelve`, `unshelve`, `take_out_of_service` and
  `put_back_in_service`.
- Who is told of the alarms, in `Client::api`: notifiers, notification groups and
  notification rules.
- The secrets of integrations and notifiers are no longer in the `Debug` of their requests.

## 0.5.0

- `Client::events`: what happened in the plant, with the audit trail, in pages or as a
  CSV or Parquet file.
- `Client::verify_events`: checks that nobody changed a journal of events.

## 0.4.0

- `Driver`, the program of an External driver: it publishes values and qualities,
  also old ones, and takes to its device what others write.

## 0.3.0

- `Client::history`: what variables had in the past, for a chart, by intervals, value
  by value or as a CSV or Parquet file.
- Integrations, transforms, conversion profiles and how the history is, in
  `Client::api`.

## 0.2.0

The library is the same as in 0.1.0. It is the first version that the repository
publishes by itself when a tag is pushed.

## 0.1.0

The first version, for the protocol 1.0 of Cokuyo:

- Logging in with a service account, or as a person with a session that several
  programs can share.
- Following the last value or every change of variables, and changes of the tree.
- Reading and writing.
- The administration of the tree, users, roles, service accounts and settings.
