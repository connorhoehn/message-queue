import { MessageFilter } from '../MessageFilter';

describe('MessageFilter', () => {
  describe('parse', () => {
    it('should parse simple equality condition', () => {
      const node = MessageFilter.parse("attribute.color = 'red'");
      expect(node).toEqual({
        type: 'condition',
        condition: {
          key: 'color',
          operator: '=',
          value: 'red',
        },
      });
    });

    it('should parse inequality condition', () => {
      const node = MessageFilter.parse("attribute.status != 'pending'");
      expect(node).toEqual({
        type: 'condition',
        condition: {
          key: 'status',
          operator: '!=',
          value: 'pending',
        },
      });
    });

    it('should parse AND expression', () => {
      const node = MessageFilter.parse("attribute.color = 'red' AND attribute.size = 'large'");
      expect(node.type).toBe('and');
      if (node.type === 'and') {
        expect(node.left.type).toBe('condition');
        expect(node.right.type).toBe('condition');
      }
    });

    it('should parse OR expression', () => {
      const node = MessageFilter.parse("attribute.color = 'red' OR attribute.color = 'blue'");
      expect(node.type).toBe('or');
      if (node.type === 'or') {
        expect(node.left.type).toBe('condition');
        expect(node.right.type).toBe('condition');
      }
    });

    it('should throw on invalid expression', () => {
      expect(() => MessageFilter.parse('invalid')).toThrow('Invalid filter expression');
    });
  });

  describe('evaluate', () => {
    it('should evaluate simple equality', () => {
      const node = MessageFilter.parse("attribute.color = 'red'");
      expect(MessageFilter.evaluate(node, { color: 'red' })).toBe(true);
      expect(MessageFilter.evaluate(node, { color: 'blue' })).toBe(false);
    });

    it('should evaluate inequality', () => {
      const node = MessageFilter.parse("attribute.status != 'pending'");
      expect(MessageFilter.evaluate(node, { status: 'complete' })).toBe(true);
      expect(MessageFilter.evaluate(node, { status: 'pending' })).toBe(false);
    });

    it('should evaluate AND expression', () => {
      const node = MessageFilter.parse("attribute.color = 'red' AND attribute.size = 'large'");
      expect(MessageFilter.evaluate(node, { color: 'red', size: 'large' })).toBe(true);
      expect(MessageFilter.evaluate(node, { color: 'red', size: 'small' })).toBe(false);
      expect(MessageFilter.evaluate(node, { color: 'blue', size: 'large' })).toBe(false);
    });

    it('should evaluate OR expression', () => {
      const node = MessageFilter.parse("attribute.color = 'red' OR attribute.color = 'blue'");
      expect(MessageFilter.evaluate(node, { color: 'red' })).toBe(true);
      expect(MessageFilter.evaluate(node, { color: 'blue' })).toBe(true);
      expect(MessageFilter.evaluate(node, { color: 'green' })).toBe(false);
    });
  });

  describe('matches', () => {
    it('should return true for matching message', () => {
      expect(MessageFilter.matches("attribute.type = 'urgent'", { type: 'urgent' })).toBe(true);
    });

    it('should return false for non-matching message', () => {
      expect(MessageFilter.matches("attribute.type = 'urgent'", { type: 'normal' })).toBe(false);
    });

    it('should return false for invalid expression', () => {
      expect(MessageFilter.matches('invalid syntax', { type: 'urgent' })).toBe(false);
    });
  });
});
