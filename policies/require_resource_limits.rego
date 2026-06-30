package main

import future.keywords.in

# Deny containers without resource limits
deny[msg] {
    input.kind == "Deployment"
    some container in input.spec.template.spec.containers
    not container.resources.limits
    msg := sprintf("Container '%s' in Deployment '%s' must define resources.limits", [container.name, input.metadata.name])
}

# Deny containers without CPU limit
deny[msg] {
    input.kind == "Deployment"
    some container in input.spec.template.spec.containers
    container.resources.limits
    not container.resources.limits.cpu
    msg := sprintf("Container '%s' in Deployment '%s' must define resources.limits.cpu", [container.name, input.metadata.name])
}

# Deny containers without memory limit
deny[msg] {
    input.kind == "Deployment"
    some container in input.spec.template.spec.containers
    container.resources.limits
    not container.resources.limits.memory
    msg := sprintf("Container '%s' in Deployment '%s' must define resources.limits.memory", [container.name, input.metadata.name])
}
