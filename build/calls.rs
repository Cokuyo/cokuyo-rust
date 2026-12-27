//! The calls of the REST API, as the services of the `.proto` files define them.

use std::collections::BTreeSet;
use std::error::Error;
use std::fmt::Write;

use protox::prost_reflect::prost_types::FileDescriptorProto;
use protox::prost_reflect::{
    DescriptorPool, FieldDescriptor, Kind, MessageDescriptor, MethodDescriptor,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// The services that the SDK uses by itself, by hand. Whoever uses it has
/// something better than their calls.
const BY_HAND: [&str; 2] = ["AuthService", "ValuesService"];

/// One `rpc` and how it is made over HTTP.
pub(crate) struct Call {
    rpc: MethodDescriptor,
    /// Whether it is a method of `Api`.
    is_offered: bool,
    /// Such as `post`.
    method: String,
    /// Such as `/api/v1/users/{id}`.
    path: String,
    /// The field of the request that is the body, or `*` for all of it.
    body: Option<String>,
    /// The field of the response that is the whole body.
    response_body: Option<String>,
    /// The fields that go in the path or in the query.
    parameters: Vec<Parameter>,
}

/// A field of a request that goes in the path or in the query.
struct Parameter {
    /// Its name, such as `folder.path`.
    name: String,
    /// The field, after those it is inside of.
    fields: Vec<FieldDescriptor>,
    is_in_path: bool,
}

/// Every call.
pub(crate) fn read(pool: &DescriptorPool) -> Result<Vec<Call>> {
    let mut calls = Vec::new();
    for service in pool.services() {
        for rpc in service.methods() {
            let name = rpc.full_name().to_owned();
            let is_offered = !BY_HAND.contains(&service.name());
            let call = call(pool, rpc, is_offered).map_err(|error| format!("{name}: {error}"))?;
            calls.push(call);
        }
    }
    Ok(calls)
}

/// Whether the answer is a file, which comes part by part and not as a message.
fn gives_a_file(rpc: &MethodDescriptor, response_body: Option<&str>) -> bool {
    let answer = rpc.output();
    let field = response_body.and_then(|field| answer.get_field_by_name(field));
    field.is_some_and(|field| field.kind() == Kind::Bytes)
}

fn call(pool: &DescriptorPool, rpc: MethodDescriptor, is_offered: bool) -> Result<Call> {
    let http = pool
        .get_extension_by_name("google.api.http")
        .ok_or("google/api/annotations.proto is missing")?;
    let options = rpc.options();
    let rule = options.get_extension(&http);
    let rule = rule.as_message().ok_or("google.api.http is no message")?;
    let text = |field: &str| {
        let value = rule.get_field_by_name(field)?;
        let text = value.as_str().filter(|text| !text.is_empty());
        text.map(str::to_owned)
    };
    let (method, path) = ["get", "post", "put", "patch", "delete"]
        .into_iter()
        .find_map(|method| Some((method.to_owned(), text(method)?)))
        .ok_or("it has no google.api.http")?;
    let (body, response_body) = (text("body"), text("response_body"));

    let in_path: Vec<&str> = path
        .split('/')
        .filter_map(|part| part.strip_prefix('{')?.strip_suffix('}'))
        .collect();
    let mut parameters = Vec::new();
    collect(&rpc.input(), &[], &mut parameters);
    for parameter in &mut parameters {
        parameter.is_in_path = in_path.contains(&parameter.name.as_str());
    }
    parameters.retain(|parameter| match body.as_deref() {
        _ if parameter.is_in_path => true,
        Some("*") => false,
        Some(field) => parameter.name != field,
        None => true,
    });
    let is_offered = is_offered && !gives_a_file(&rpc, response_body.as_deref());
    Ok(Call {
        rpc,
        is_offered,
        method,
        path,
        body,
        response_body,
        parameters,
    })
}

/// Adds the fields of `message`, with those of the messages inside it.
fn collect(message: &MessageDescriptor, inside: &[FieldDescriptor], all: &mut Vec<Parameter>) {
    for field in message.fields() {
        let mut fields = inside.to_vec();
        fields.push(field.clone());
        match field.kind() {
            Kind::Message(message) if !field.is_list() && fields.len() < 3 => {
                collect(&message, &fields, all);
            }
            _ => {
                let name: Vec<&str> = fields.iter().map(FieldDescriptor::name).collect();
                all.push(Parameter {
                    name: name.join("."),
                    fields,
                    is_in_path: false,
                });
            }
        }
    }
}

/// The implementation of `Call` for each request, and the methods of `Api`.
pub(crate) fn to_rust(calls: &[Call]) -> Result<String> {
    let mut code = String::new();
    for call in calls {
        call.implementation(&mut code)?;
    }
    writeln!(code, "impl Api<'_> {{")?;
    for call in calls.iter().filter(|call| call.is_offered) {
        call.method(&mut code)?;
    }
    writeln!(code, "}}")?;
    Ok(code)
}

impl Call {
    fn implementation(&self, code: &mut String) -> Result<()> {
        let (request, answer) = (self.rpc.input(), self.rpc.output());
        writeln!(code, "impl Call for wire::{} {{", request.name())?;
        writeln!(code, "    type Answer = wire::{};", answer.name())?;
        let method = self.method.to_uppercase();
        writeln!(code, "    const METHOD: Method = Method::{method};")?;
        writeln!(code, "    const PATH: &'static str = {:?};", self.path)?;
        let has_message = self.body.as_deref() == Some("*");
        writeln!(code, "    const HAS_MESSAGE: bool = {has_message};")?;
        writeln!(code, "    const PARAMETERS: &'static [Parameter] = &[")?;
        for parameter in &self.parameters {
            let numbers: Vec<u32> = parameter
                .fields
                .iter()
                .map(FieldDescriptor::number)
                .collect();
            writeln!(
                code,
                "        Parameter {{ name: {:?}, numbers: &{numbers:?}, kind: {}, is_in_path: {} }},",
                parameter.name,
                kind(parameter)?,
                parameter.is_in_path,
            )?;
        }
        writeln!(code, "    ];")?;
        if let Some(field) = self.body.as_deref().filter(|field| *field != "*") {
            writeln!(
                code,
                "    fn yaml(&self) -> Option<&str> {{ Some(&self.{field}) }}"
            )?;
        }
        let yaml = self.response_body.as_ref();
        if let Some(field) = yaml.filter(|field| !gives_a_file(&self.rpc, Some(field))) {
            writeln!(
                code,
                "    fn of_yaml({field}: String) -> Option<Self::Answer> \
                 {{ Some(Self::Answer {{ {field} }}) }}"
            )?;
        }
        writeln!(code, "}}")?;
        if self.rpc.output().get_field_by_name("next_cursor").is_some() {
            writeln!(
                code,
                "impl Paged for wire::{} {{\n    \
                 fn go_to(&mut self, cursor: String) {{ self.cursor = cursor; }}\n    \
                 fn next_of(answer: &Self::Answer) -> &str {{ &answer.next_cursor }}\n}}",
                request.name()
            )?;
        }
        Ok(())
    }

    fn method(&self, code: &mut String) -> Result<()> {
        let service = self.rpc.parent_service();
        let file = service.parent_file();
        let file = file.file_descriptor_proto();
        let (request, answer) = (self.rpc.input(), self.rpc.output());
        let own = comment(file, self.rpc.path());
        let of_request = comment(file, request.path());
        for (position, text) in [of_request, own]
            .iter()
            .filter(|text| !text.is_empty())
            .enumerate()
        {
            if position > 0 {
                writeln!(code, "    ///")?;
            }
            for line in text.lines() {
                writeln!(code, "    /// {line}")?;
            }
        }
        writeln!(
            code,
            "    ///\n    /// # Errors\n    ///\n    \
             /// Why the server refused it, or why it could not be asked."
        )?;
        writeln!(
            code,
            "    pub async fn {}(self, request: wire::{}) -> Result<wire::{}, crate::Error> {{\n        \
             self.call(request).await\n    }}",
            snake(self.rpc.name()),
            request.name(),
            answer.name(),
        )?;
        Ok(())
    }
}

/// How a parameter is written, in Rust.
fn kind(parameter: &Parameter) -> Result<String> {
    let field = parameter.fields.last().ok_or("a parameter has no field")?;
    match field.kind() {
        Kind::Uint32 | Kind::Uint64 => Ok("Kind::Number".to_owned()),
        Kind::Bool => Ok("Kind::Boolean".to_owned()),
        Kind::String => Ok("Kind::Text".to_owned()),
        Kind::Enum(names) => {
            let values = names.values();
            let values: Vec<_> = values
                .map(|value| (value.number(), value.name().to_owned()))
                .collect();
            Ok(format!("Kind::Name(&{values:?})"))
        }
        other => Err(format!(
            "the field {} is of the type {other:?}, which no path or query can have yet",
            parameter.name
        )
        .into()),
    }
}

fn snake(name: &str) -> String {
    let mut snake = String::new();
    for letter in name.chars() {
        if letter.is_uppercase() && !snake.is_empty() {
            snake.push('_');
        }
        snake.extend(letter.to_lowercase());
    }
    snake
}

/// What the public part of the SDK gives outside of the calls of `Api`.
const ALSO_GIVEN: [&str; 2] = [
    "lirays.v1.GetCurrentAccountResponse",
    "lirays.v1.TreeChange",
];

/// The messages and enums that the methods of `Api` use, to give them a public
/// name.
pub(crate) fn messages(pool: &DescriptorPool, calls: &[Call]) -> Result<String> {
    let mut names = BTreeSet::new();
    for name in ALSO_GIVEN {
        let message = pool.get_message_by_name(name);
        let message = message.ok_or_else(|| format!("there is no {name}"))?;
        reach(&message, &mut names);
    }
    for call in calls.iter().filter(|call| call.is_offered) {
        reach(&call.rpc.input(), &mut names);
        reach(&call.rpc.output(), &mut names);
    }
    let names = names.iter();
    Ok(names
        .map(|name| format!("pub use crate::wire::{name};\n"))
        .collect())
}

fn reach(message: &MessageDescriptor, names: &mut BTreeSet<String>) {
    // A map is of the standard library.
    if message.is_map_entry() || !names.insert(message.name().to_owned()) {
        return;
    }
    if message.oneofs().any(|oneof| !oneof.is_synthetic()) {
        names.insert(snake(message.name()));
    }
    for field in message.fields() {
        match field.kind() {
            Kind::Message(inside) => reach(&inside, names),
            Kind::Enum(inside) => {
                names.insert(inside.name().to_owned());
            }
            _ => {}
        }
    }
}

/// The comment before something in a `.proto` file, given its path in it.
fn comment(file: &FileDescriptorProto, path: &[i32]) -> String {
    let locations = file.source_code_info.iter().flat_map(|info| &info.location);
    let comment = locations
        .filter(|location| location.path == path)
        .find_map(|location| location.leading_comments.as_deref());
    let lines = comment.unwrap_or_default().lines();
    let lines: Vec<_> = lines
        .map(|line| line.strip_prefix(' ').unwrap_or(line).trim_end())
        .collect();
    lines.join("\n").trim().to_owned()
}
