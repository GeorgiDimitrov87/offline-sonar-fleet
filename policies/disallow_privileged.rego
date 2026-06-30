package main

import future.keywords.in

# Deny containers that allow privilege escalation
deny[msg] {
    input.kind == "Deployment"
    some container in input.spec.template.spec.containers
    not container.securityContext.allowPrivilegeEscalation == false
    msg := sprintf("Container '%s' in Deployment '%s' must set securityContext.allowPrivilegeEscalation to false", [container.name, input.metadata.name])
}

# Deny containers that do not explicitly disallow privilege escalation (missing field)
deny[msg] {
    input.kind == "Deployment"
    some container in input.spec.template.spec.containers
    not has_field(container, "securityContext")
    msg := sprintf("Container '%s' in Deployment '%s' is missing securityContext (must set allowPrivilegeEscalation: false)", [container.name, input.metadata.name])
}

has_field(obj, field) {
    obj[field]
}
