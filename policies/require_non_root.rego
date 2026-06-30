package main

import future.keywords.in

# Deny pods that do not set runAsNonRoot: true in pod security context
deny[msg] {
    input.kind == "Deployment"
    not input.spec.template.spec.securityContext.runAsNonRoot == true
    msg := sprintf("Deployment '%s' must set spec.template.spec.securityContext.runAsNonRoot to true", [input.metadata.name])
}
