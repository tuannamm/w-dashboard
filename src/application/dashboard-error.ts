export class DashboardError extends Error {
  constructor(
    readonly code:
      | 'FORBIDDEN'
      | 'PROJECT_NOT_FOUND'
      | 'VALIDATION_ERROR'
      | 'UNAUTHENTICATED',
    readonly statusCode: number,
  ) {
    super(code);
  }
}
