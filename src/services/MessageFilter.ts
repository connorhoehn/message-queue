// Simple filter expression parser and evaluator
// Supports: attribute.key = 'value' AND/OR attribute.key2 = 'value2'

interface FilterCondition {
  key: string;
  operator: '=' | '!=';
  value: string;
}

type FilterNode = {
  type: 'condition';
  condition: FilterCondition;
} | {
  type: 'and';
  left: FilterNode;
  right: FilterNode;
} | {
  type: 'or';
  left: FilterNode;
  right: FilterNode;
};

export class MessageFilter {
  static parse(expression: string): FilterNode {
    // Remove extra whitespace
    expression = expression.trim();

    // Handle AND/OR operators
    const orMatch = expression.match(/^(.+?)\s+OR\s+(.+)$/i);
    if (orMatch) {
      return {
        type: 'or',
        left: this.parse(orMatch[1]),
        right: this.parse(orMatch[2]),
      };
    }

    const andMatch = expression.match(/^(.+?)\s+AND\s+(.+)$/i);
    if (andMatch) {
      return {
        type: 'and',
        left: this.parse(andMatch[1]),
        right: this.parse(andMatch[2]),
      };
    }

    // Parse single condition: attribute.key = 'value'
    const conditionMatch = expression.match(/^attribute\.(\w+)\s*(=|!=)\s*'([^']*)'$/);
    if (!conditionMatch) {
      throw new Error(`Invalid filter expression: ${expression}`);
    }

    return {
      type: 'condition',
      condition: {
        key: conditionMatch[1],
        operator: conditionMatch[2] as '=' | '!=',
        value: conditionMatch[3],
      },
    };
  }

  static evaluate(node: FilterNode, attributes: Record<string, string>): boolean {
    if (node.type === 'condition') {
      const { key, operator, value } = node.condition;
      const attrValue = attributes[key];

      if (operator === '=') {
        return attrValue === value;
      } else {
        return attrValue !== value;
      }
    } else if (node.type === 'and') {
      return this.evaluate(node.left, attributes) && this.evaluate(node.right, attributes);
    } else {
      // or
      return this.evaluate(node.left, attributes) || this.evaluate(node.right, attributes);
    }
  }

  static matches(expression: string, attributes: Record<string, string>): boolean {
    try {
      const node = this.parse(expression);
      return this.evaluate(node, attributes);
    } catch (err) {
      // Invalid expression - don't match
      return false;
    }
  }
}
