variable "project" {
  description = "Google Cloud project that receives everything"
  type        = string
}

variable "region" {
  type    = string
  default = "europe-west3"
}

variable "prefix" {
  description = "Start of every resource name"
  type        = string
  default     = "group9-ai4i"
}

variable "consumer_image" {
  description = "Container image of consumer/"
  type        = string
}

variable "dashboard_image" {
  description = "Container image of dashboard/"
  type        = string
}

variable "schedules_paused" {
  description = "Paused by default, so nothing costs money by accident"
  type        = bool
  default     = true
}
