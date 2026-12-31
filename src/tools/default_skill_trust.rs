//! Kernel skill trust root.
//!
//! The committed value is an Ed25519 **public** key and the signatures of the
//! built-in default skills. The matching private key is never stored in the
//! repository. Local developers generate a separate publisher key with
//! `skill trust-init`.

/// Base64 Ed25519 public key for the kernel default-skill publisher.
pub const KERNEL_SKILL_TRUST_ROOT_PUB: &str = "eqw2Q7Oq8fzC2sHTWXAByuSDEeD2aQHU6Itul/UMBNE=";

/// `(skill_iri, signature_base64)` for each built-in default skill.
pub const DEFAULT_SKILL_SIGNATURES: &[(&str, &str)] = &[
    (
        "iri://skills/code_execute",
        "fkp8T5thdcPnHglrUCXlHWiXr5FLk2YFVjdLdAGh6oy3Y04CjvLIdLv1wsv2Fl47yfjXxbvcJQM/OR2gKEJVAA==",
    ),
    (
        "iri://skills/convert_skill",
        "N4GiBKeEavQW+mPctgSttmPTSf6qB1itqLTcEId7ebPwwXyWvybxiiKN70jJcNld2srnvGv05lzwnsETVrsPBA==",
    ),
    (
        "iri://skills/create_skill",
        "qzzWiIqSBioF0ELn0dNE9ikZwoqNgXwwo3J9RmL8XKmyf9thGwhOkify4wh0h4pjodyjMZCDu39V2STb+FNhDQ==",
    ),
    (
        "iri://skills/file_read",
        "eeX5EDHHXKi7H7Ov71L4ruaFA/8X9vY7/i2KcDKL7eeOLPZpDUJ0A4q7dycurRe3AuE+yAbjUHjfomCOnIkdBw==",
    ),
    (
        "iri://skills/file_write",
        "jZqIr0HTcMg24PUvNEM5r+6XYc/YDW/fAF7Pb2QdZG7Xr0bvBBZ2m2JrSheM1buKYCB1iki2b5ca7iZ7BiIEDA==",
    ),
    (
        "iri://skills/http_request",
        "j9yIiYFGk3MG7RWmF7VHkIwbXf8iuOhnOH0TWy501rBn9K9HkyOsDsdKSmf6Rvb5EjV/kozNAJhRTppAFUc8CA==",
    ),
    (
        "iri://skills/jsonld_validate",
        "2jnkHQEQZoxdXN/VZIMLus0l+R/MT3y55X5A36urN3o/cescFhxSq6Y3JwRdoFKjXgy7k3lnTf5VBEu0HsU8BQ==",
    ),
    (
        "iri://skills/llm_chat",
        "r2b1A6CiMZ3ghmimejO/m0UOhM8tOZTneLBvTdGclvxN4jqjlEiNfJVxJoVrw8QGJmQ6VOLUFpu2AMFOzpUxCA==",
    ),
];
