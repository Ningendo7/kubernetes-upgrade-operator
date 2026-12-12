{{- /*
  Image tags. A release packages the chart at its own version and tags the
  images v<version>. The chart in the repository is 0.0.0-dev, for which no
  image is released, so it takes latest.
*/ -}}
{{- define "kubernetes-upgrade-operator.imageTag" -}}
{{- .Values.manager.image.tag | default (ternary "latest" (printf "v%s" .Chart.AppVersion) (eq .Chart.AppVersion "0.0.0-dev")) -}}
{{- end }}

{{- /*
  The executor image, at the manager's tag unless executor.image.tag is set,
  so a release never pairs its manager with another release's executor.
*/ -}}
{{- define "kubernetes-upgrade-operator.executorImage" -}}
{{- $repository := .Values.executor.image.repository -}}
{{- if contains "@" $repository -}}
{{- $repository -}}
{{- else -}}
{{- printf "%s:%s" $repository (.Values.executor.image.tag | default (include "kubernetes-upgrade-operator.imageTag" .)) -}}
{{- end -}}
{{- end }}
