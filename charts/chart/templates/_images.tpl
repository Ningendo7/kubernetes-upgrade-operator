{{- /*
  Image tags. A release packages the chart at its own version and tags the
  images v<version>. The chart in the repository is 0.0.0-dev, for which no
  image is released, so it takes latest.
*/ -}}
{{- define "kubernetes-upgrade-operator.imageTag" -}}
{{- .Values.manager.image.tag | default (ternary "latest" (printf "v%s" .Chart.AppVersion) (eq .Chart.AppVersion "0.0.0-dev")) -}}
{{- end }}

{{- /*
  The manager image. A release sets manager.image.digest to the image it
  built, so a tag moved later cannot change what runs; the tag is kept
  alongside it for whoever reads the Deployment. A tag set by hand selects
  another image, so the release's digest is dropped with it.
*/ -}}
{{- define "kubernetes-upgrade-operator.managerImage" -}}
{{- $image := .Values.manager.image -}}
{{- if contains "@" $image.repository -}}
{{- $image.repository -}}
{{- else -}}
{{- $ref := printf "%s:%s" $image.repository (include "kubernetes-upgrade-operator.imageTag" .) -}}
{{- if and $image.digest (not $image.tag) -}}
{{- $ref = printf "%s@%s" $ref $image.digest -}}
{{- end -}}
{{- $ref -}}
{{- end -}}
{{- end }}

{{- /*
  The executor image, at the manager's tag unless executor.image.tag is set,
  so a release never pairs its manager with another release's executor. Its
  digest is dropped when either tag is set by hand, as the manager's is.
*/ -}}
{{- define "kubernetes-upgrade-operator.executorImage" -}}
{{- $image := .Values.executor.image -}}
{{- if contains "@" $image.repository -}}
{{- $image.repository -}}
{{- else -}}
{{- $ref := printf "%s:%s" $image.repository ($image.tag | default (include "kubernetes-upgrade-operator.imageTag" .)) -}}
{{- if and $image.digest (not $image.tag) (not .Values.manager.image.tag) -}}
{{- $ref = printf "%s@%s" $ref $image.digest -}}
{{- end -}}
{{- $ref -}}
{{- end -}}
{{- end }}
