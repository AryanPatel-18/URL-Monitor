/**
 * Exact TypeScript mirrors of UrlMonitor common DTOs:
 * - UrlMonitor/src/main/java/com/example/UrlMonitor/common/ApiErrorResponse.java
 * - UrlMonitor/src/main/java/com/example/UrlMonitor/incident/PagedResponse.java
 */

export interface FieldValidationError {
  field: string;
  message: string;
}

export interface ApiErrorResponse {
  timestamp: string;
  status: number;
  error: string;
  message: string;
  path: string;
  fieldErrors: FieldValidationError[];
}

export interface PagedResponse<T> {
  items: T[];
  page: number;
  size: number;
  totalElements: number;
  totalPages: number;
  hasNext: boolean;
}
